from datetime import datetime
from typing import Annotated, Literal, Optional

from fastapi import APIRouter, BackgroundTasks, Depends, Path, Query, Request
from pydantic import Field
from sqlalchemy.ext.asyncio import AsyncSession

from app.clients.db import get_db
from app.depends.jwt_guard import verify_karat_admin, verify_superuser
from app.models.shl_solver import ActionType
from app.models.user import CreditType, User
from app.schemas.admin import (
    AdminCreditLogItem,
    AdminCreditLogListResponse,
    AdminFXCMMarketSyncStatusResponse,
    AdminFXCMMarketSyncTriggerResponse,
    AdminTokenRecordItem,
    AdminTokenRecordListResponse,
    AdminUserDetail,
    AdminUserListResponse,
    AdminUserUpdateRequest,
    AdminWalletListResponse,
    AdminWalletRechargeRequest,
    AdminWalletRechargeResponse,
    AdminWalletSummary,
    AdminWalletDeductRequest,
    AdminWalletDeductResponse,
)
from app.schemas.karat import (
    KaratEvaluationReport,
    KaratShareStatusResponse,
    KaratUserProfileData,
    KaratUserProfileUpdatePayload,
)
from app.schemas.karat_admin import (
    KaratAdminDepartmentCreateRequest,
    KaratAdminDepartmentItem,
    KaratAdminDepartmentUpdateRequest,
    KaratAdminExamBanAuditListResponse,
    KaratAdminExamBanUpdateRequest,
    KaratAdminFilterOptionsResponse,
    KaratAdminOverviewResponse,
    KaratAdminProfileModalResponse,
    KaratAdminQuestionSetItem,
    KaratAdminQuestionSetUpdateRequest,
    KaratAdminResetDecision,
    KaratAdminResetList,
    KaratAdminUserExamBanDetailResponse,
    KaratMaintenanceRequest,
    KaratMaintenanceResponse,
    KaratAdminSessionDetailResponse,
    KaratAdminSessionListResponse,
)
from app.schemas.response import APIResponse
from app.services.admin import admin_service
from app.services.karat.admin_analytics import karat_admin_analytics_service
from app.services.karat.profile_service import (
    create_department,
    delete_department,
    get_admin_filter_options,
    get_admin_profile_modal_data,
    get_user_exam_ban_detail,
    list_departments,
    list_exam_ban_audit,
    set_user_exam_ban,
    update_department,
    upsert_karat_user_profile,
)
from app.services.karat.session_quota import list_quota_resets, review_quota_reset
from app.services.karat.question_maintenance import (
    background_maintenance, maintenance_status, start_maintenance,
)
from app.services.karat.evaluator import (
    enable_session_share,
    get_evaluation_report,
    revoke_session_share,
)
from app.services.wallet_service import wallet_service
from app.services.fxcm_market_sync import (
    fxcm_market_sync_scheduler,
    fxcm_market_sync_service,
)


superuser_router = APIRouter(dependencies=[Depends(verify_superuser)])
# Department administration and all non-Karat operations remain superuser-only.
karat_insights_router = APIRouter(dependencies=[Depends(verify_karat_admin)])

KaratPathId = Annotated[int, Path(gt=0, le=2_147_483_647)]
KaratFilterId = Annotated[int, Field(gt=0, le=2_147_483_647)]
SpmFilter = Literal["all", "mine", "unassigned"] | KaratFilterId
DepartmentFilter = Literal["all", "none", "unassigned"] | KaratFilterId


def _karat_spm_scope(user: User, spm_filter: SpmFilter | None) -> str:
    return str(spm_filter) if spm_filter is not None else ("all" if user.is_superuser else "mine")


@superuser_router.get(
    "/users",
    response_model=APIResponse[AdminUserListResponse],
    summary="分页查询用户列表",
    description="支持按邮箱、用户名、手机号模糊查询，并返回每个用户的钱包汇总信息。",
)
async def list_admin_users(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(20, ge=1, le=100, description="每页条数，最大 100"),
    keyword: Optional[str] = Query(None, description="邮箱、用户名、手机号关键字"),
    is_active: Optional[bool] = Query(None, description="按账号启用状态过滤"),
    is_staff: Optional[bool] = Query(None, description="按员工账号状态过滤"),
    is_superuser: Optional[bool] = Query(None, description="按超级管理员状态过滤"),
    is_karat_admin: Optional[bool] = Query(None, description="按 Karat 管理员角色过滤"),
    can_use_karat_autopilot: Optional[bool] = Query(
        None, description="按 Karat 直通车测试权限过滤"
    ),
    start_at: Optional[datetime] = Query(None, description="注册开始时间，ISO 8601 格式"),
    end_at: Optional[datetime] = Query(None, description="注册结束时间，ISO 8601 格式"),
    min_credits: Optional[int] = Query(None, ge=0, description="算力总余额下限"),
    max_credits: Optional[int] = Query(None, ge=0, description="算力总余额上限"),
    sort_by: Optional[
        Literal["created_at", "wallet_total_credits", "total_token_count", "username"]
    ] = Query(None, description="排序字段"),
    sort_order: Literal["asc", "desc"] = Query("desc", description="排序方向：asc 或 desc"),
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.list_users(
        db=db,
        page=page,
        page_size=page_size,
        keyword=keyword,
        is_active=is_active,
        is_staff=is_staff,
        is_superuser=is_superuser,
        is_karat_admin=is_karat_admin,
        can_use_karat_autopilot=can_use_karat_autopilot,
        start_at=start_at,
        end_at=end_at,
        min_credits=min_credits,
        max_credits=max_credits,
        sort_by=sort_by,
        sort_order=sort_order,
    )
    return APIResponse(data=data)


@superuser_router.get(
    "/users/{user_id}",
    response_model=APIResponse[AdminUserDetail],
    summary="获取用户详情",
    description="返回用户基础信息、钱包余额和关联流水统计。",
)
async def get_admin_user_detail(
    user_id: int,
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.get_user_detail(db=db, user_id=user_id)
    return APIResponse(data=data)


@superuser_router.patch(
    "/users/{user_id}",
    response_model=APIResponse[AdminUserDetail],
    summary="更新用户资料和权限",
    description="仅超级管理员可修改用户资料、账号状态、员工与管理员角色、Karat 直通车权限。",
)
async def update_admin_user(
    user_id: int,
    payload: AdminUserUpdateRequest,
    current_user: User = Depends(verify_superuser),
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.update_user(
        db=db,
        user_id=user_id,
        payload=payload,
        operator_user_id=current_user.id,
    )
    return APIResponse(message="用户信息更新成功", data=data)


@superuser_router.get(
    "/wallets",
    response_model=APIResponse[AdminWalletListResponse],
    summary="分页查询钱包列表",
    description="返回用户钱包余额，可按关键字过滤，并可只看已创建钱包的用户。",
)
async def list_admin_wallets(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(20, ge=1, le=100, description="每页条数，最大 100"),
    keyword: Optional[str] = Query(None, description="邮箱、用户名、手机号关键字"),
    only_with_wallet: bool = Query(False, description="是否只返回已创建钱包的用户"),
    has_paid_credits: Optional[bool] = Query(
        None, description="是否筛选有付费算力的用户"
    ),
    min_total_credits: Optional[int] = Query(None, ge=0, description="总算力余额下限"),
    max_total_credits: Optional[int] = Query(None, ge=0, description="总算力余额上限"),
    sort_by: Optional[
        Literal[
            "created_at",
            "username",
            "free_credits",
            "paid_credits",
            "total_credits",
            "last_reset_date",
        ]
    ] = Query(None, description="排序字段"),
    sort_order: Literal["asc", "desc"] = Query("desc", description="排序方向：asc 或 desc"),
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.list_wallets(
        db=db,
        page=page,
        page_size=page_size,
        keyword=keyword,
        only_with_wallet=only_with_wallet,
        has_paid_credits=has_paid_credits,
        min_total_credits=min_total_credits,
        max_total_credits=max_total_credits,
        sort_by=sort_by,
        sort_order=sort_order,
    )
    return APIResponse(data=data)


@superuser_router.get(
    "/wallets/{user_id}",
    response_model=APIResponse[AdminWalletSummary],
    summary="获取用户钱包详情",
    description="按用户 ID 获取钱包余额、最近重置时间和钱包记录时间。",
)
async def get_admin_wallet_detail(
    user_id: int,
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.get_wallet_detail(db=db, user_id=user_id)
    return APIResponse(data=data)


@superuser_router.post(
    "/wallets/{user_id}/recharge",
    response_model=APIResponse[AdminWalletRechargeResponse],
    summary="给用户钱包充值",
    description="向指定用户的钱包增加付费算力，并同步写入 user_credit_log 流水。",
)
async def recharge_admin_wallet(
    user_id: int,
    payload: AdminWalletRechargeRequest,
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.recharge_wallet(
        db=db,
        user_id=user_id,
        amount=payload.amount,
    )
    return APIResponse(message="钱包充值成功", data=data)


@superuser_router.post(
    "/wallets/{user_id}/deduct",
    response_model=APIResponse[AdminWalletDeductResponse],
    summary="人工扣减用户算力",
    description="按指定算力类型扣减，余额不足时拒绝；记录操作人和原因。",
)
async def deduct_admin_wallet(
    user_id: int,
    payload: AdminWalletDeductRequest,
    current_user: User = Depends(verify_superuser),
    db: AsyncSession = Depends(get_db),
):
    data = await wallet_service.deduct_admin_credit(
        db=db, user_id=user_id, amount=payload.amount,
        credit_type=payload.credit_type, reason=payload.reason,
        operator_user_id=current_user.id,
    )
    return APIResponse(message="算力扣减成功", data=data)


@superuser_router.get(
    "/credit-logs",
    response_model=APIResponse[AdminCreditLogListResponse],
    summary="分页查询消费记录",
    description="消费记录基于 user_credit_log，可按用户、点数类型、动作类型和时间范围筛选。",
)
async def list_admin_credit_logs(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(20, ge=1, le=100, description="每页条数，最大 100"),
    user_id: Optional[int] = Query(None, description="按用户 ID 过滤"),
    keyword: Optional[str] = Query(None, description="按邮箱或用户名模糊查询"),
    credit_type: Optional[CreditType] = Query(None, description="点数类型过滤"),
    action_type: Optional[ActionType] = Query(None, description="动作类型过滤"),
    amount_direction: Optional[Literal["positive", "negative"]] = Query(
        None, description="变动方向过滤：positive 增加，negative 消耗/扣减"
    ),
    start_at: Optional[datetime] = Query(None, description="开始时间，ISO 8601 格式"),
    end_at: Optional[datetime] = Query(None, description="结束时间，ISO 8601 格式"),
    sort_by: Optional[
        Literal["created_at", "amount", "balance_after", "username"]
    ] = Query(None, description="排序字段"),
    sort_order: Literal["asc", "desc"] = Query("desc", description="排序方向：asc 或 desc"),
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.list_credit_logs(
        db=db,
        page=page,
        page_size=page_size,
        user_id=user_id,
        keyword=keyword,
        credit_type=credit_type,
        action_type=action_type,
        amount_direction=amount_direction,
        start_at=start_at,
        end_at=end_at,
        sort_by=sort_by,
        sort_order=sort_order,
    )
    return APIResponse(data=data)


@superuser_router.get(
    "/credit-logs/{log_id}",
    response_model=APIResponse[AdminCreditLogItem],
    summary="获取单条消费记录详情",
)
async def get_admin_credit_log_detail(
    log_id: int,
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.get_credit_log_detail(db=db, log_id=log_id)
    return APIResponse(data=data)


@superuser_router.get(
    "/token-records",
    response_model=APIResponse[AdminTokenRecordListResponse],
    summary="分页查询 Token 记录",
    description="基于 token_record 表，可按用户、模型、IP、请求路径和时间范围筛选。",
)
async def list_admin_token_records(
    page: int = Query(1, ge=1, description="页码，从 1 开始"),
    page_size: int = Query(20, ge=1, le=100, description="每页条数，最大 100"),
    user_id: Optional[int] = Query(None, description="按用户 ID 过滤"),
    keyword: Optional[str] = Query(
        None, description="按邮箱、用户名、IP、请求路径或模型模糊查询"
    ),
    model: Optional[str] = Query(None, description="按模型名称模糊过滤"),
    request_path: Optional[str] = Query(None, description="按请求路径模糊过滤"),
    ip: Optional[str] = Query(None, description="按来源 IP 模糊过滤"),
    min_tokens: Optional[int] = Query(None, ge=0, description="Token 数下限"),
    max_tokens: Optional[int] = Query(None, ge=0, description="Token 数上限"),
    start_at: Optional[datetime] = Query(None, description="开始时间，ISO 8601 格式"),
    end_at: Optional[datetime] = Query(None, description="结束时间，ISO 8601 格式"),
    sort_by: Optional[
        Literal["created_at", "token_count", "model", "username"]
    ] = Query(None, description="排序字段"),
    sort_order: Literal["asc", "desc"] = Query("desc", description="排序方向：asc 或 desc"),
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.list_token_records(
        db=db,
        page=page,
        page_size=page_size,
        user_id=user_id,
        keyword=keyword,
        model=model,
        request_path=request_path,
        ip=ip,
        min_tokens=min_tokens,
        max_tokens=max_tokens,
        start_at=start_at,
        end_at=end_at,
        sort_by=sort_by,
        sort_order=sort_order,
    )
    return APIResponse(data=data)


@superuser_router.get(
    "/token-records/{record_id}",
    response_model=APIResponse[AdminTokenRecordItem],
    summary="获取单条 Token 记录详情",
)
async def get_admin_token_record_detail(
    record_id: int,
    db: AsyncSession = Depends(get_db),
):
    data = await admin_service.get_token_record_detail(db=db, record_id=record_id)
    return APIResponse(data=data)


@superuser_router.get(
    "/market-data/status",
    response_model=APIResponse[AdminFXCMMarketSyncStatusResponse],
    summary="查看 FXCM 市场数据同步状态",
    description="返回本地 FXCM 品种、别名、K 线和同步状态数量，以及当前调度配置。",
)
async def get_market_data_sync_status(
    db: AsyncSession = Depends(get_db),
):
    payload = await fxcm_market_sync_service.get_status(db)
    payload["scheduler_running"] = fxcm_market_sync_scheduler.is_running()
    return APIResponse(data=AdminFXCMMarketSyncStatusResponse.model_validate(payload))


@superuser_router.post(
    "/market-data/sync",
    response_model=APIResponse[AdminFXCMMarketSyncTriggerResponse],
    summary="手动触发 FXCM 市场数据同步",
    description="mode 支持 all、metadata、bars；bars 默认会强制忽略 next_sync_from。",
)
async def trigger_market_data_sync(
    mode: str = Query(
        "all",
        pattern="^(all|metadata|bars)$",
        description="同步模式：all、metadata、bars",
    ),
    force_due: bool = Query(
        True,
        description="仅对 bars 或 all 有效，是否忽略 next_sync_from 直接执行到期状态。",
    ),
    db: AsyncSession = Depends(get_db),
):
    result = await fxcm_market_sync_service.run_manual(
        db,
        mode=mode,
        force_due=force_due,
    )
    return APIResponse(
        data=AdminFXCMMarketSyncTriggerResponse.model_validate(result.to_dict())
    )


# ============================================================
# Karat Mock Interview CMS Analytics & Session Inspector
# ============================================================


@karat_insights_router.get(
    "/karat/overview",
    response_model=APIResponse[KaratAdminOverviewResponse],
    summary="获取 Karat 模拟考全景运营洞察与体验诊断",
)
async def get_admin_karat_overview(
    days: Optional[int] = Query(
        None, ge=1, le=365, description="统计时间窗口（天），不传为全部历史"
    ),
    spm_filter: SpmFilter | None = Query(None),
    department_filter: DepartmentFilter = Query("all"),
    current_user: User = Depends(verify_karat_admin),
    db: AsyncSession = Depends(get_db),
):
    data = await karat_admin_analytics_service.get_overview(
        db=db,
        days=days,
        spm_filter=_karat_spm_scope(current_user, spm_filter),
        department_filter=str(department_filter),
        current_user_id=current_user.id,
    )
    return APIResponse(data=data)


@karat_insights_router.get(
    "/karat/sessions",
    response_model=APIResponse[KaratAdminSessionListResponse],
    summary="分页查询 Karat 模拟考场次明细与异常标记",
)
async def list_admin_karat_sessions(
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    keyword: Optional[str] = Query(None),
    domain: Optional[str] = Query(None),
    interview_language: Optional[str] = Query(None),
    mode: Optional[str] = Query(None),
    phase: Optional[str] = Query(None),
    recommendation: Optional[str] = Query(None),
    anomaly_only: bool = Query(False),
    banned_only: bool = Query(False),
    is_redo: Optional[bool] = Query(None),
    days: Optional[int] = Query(None, ge=1, le=365),
    spm_filter: SpmFilter | None = Query(None),
    department_filter: DepartmentFilter = Query("all"),
    sort_by: Optional[
        Literal[
            "created_at",
            "username",
            "overall_score",
            "avg_latency_ms",
            "duration_used_seconds",
            "unlocked_part",
            "hint_count",
            "turn_count",
            "friction_count",
        ]
    ] = Query(None),
    sort_order: Literal["asc", "desc"] = Query("desc"),
    current_user: User = Depends(verify_karat_admin),
    db: AsyncSession = Depends(get_db),
):
    data = await karat_admin_analytics_service.list_sessions(
        db=db,
        page=page,
        page_size=page_size,
        keyword=keyword,
        domain=domain,
        interview_language=interview_language,
        mode=mode,
        phase=phase,
        recommendation=recommendation,
        anomaly_only=anomaly_only,
        banned_only=banned_only,
        is_redo=is_redo,
        days=days,
        spm_filter=_karat_spm_scope(current_user, spm_filter),
        department_filter=str(department_filter),
        current_user_id=current_user.id,
        sort_by=sort_by,
        sort_order=sort_order,
    )
    return APIResponse(data=data)


@karat_insights_router.get(
    "/karat/sessions/{session_uid}",
    response_model=APIResponse[KaratAdminSessionDetailResponse],
    summary="获取单场 Karat 模拟考全景回放详情（逐字稿/延迟/代码快照/复盘私教）",
)
async def get_admin_karat_session_detail(
    session_uid: str,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await karat_admin_analytics_service.get_session_detail(
            db=db, session_uid=session_uid
        )
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))


@karat_insights_router.get(
    "/karat/quota-reset-requests", response_model=APIResponse[KaratAdminResetList],
    summary="查看 Karat 当日开考额度重置申请与审批记录",
)
async def list_karat_quota_resets(
    status: Literal["pending", "approved", "rejected", "expired", "all"] = "pending",
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
):
    return APIResponse(data=await list_quota_resets(db, status, page, page_size))


@karat_insights_router.patch(
    "/karat/quota-reset-requests/{request_id}", response_model=APIResponse,
    summary="同意或拒绝 Karat 当日开考额度重置申请",
)
async def review_karat_quota_reset(
    request_id: int, payload: KaratAdminResetDecision,
    db: AsyncSession = Depends(get_db), user: User = Depends(verify_karat_admin),
):
    try:
        await review_quota_reset(db, request_id, user.id, payload.decision)
        return APIResponse(data={"id": request_id, "status": payload.decision})
    except LookupError as exc:
        await db.rollback()
        return APIResponse(code=404, message=str(exc))
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=409, message=str(exc))


@karat_insights_router.get(
    "/karat/question-sets",
    response_model=APIResponse[list[KaratAdminQuestionSetItem]],
    summary="获取 Karat 题库健康度与使用指标",
)
async def list_admin_karat_question_sets(
    db: AsyncSession = Depends(get_db),
):
    data = await karat_admin_analytics_service.list_question_sets(db=db)
    return APIResponse(data=data)


@karat_insights_router.get(
    "/karat/question-sets/maintenance",
    response_model=APIResponse[KaratMaintenanceResponse],
    summary="查看 AI 题库检查或修复进度及可用模型",
)
async def get_karat_maintenance(db: AsyncSession = Depends(get_db)):
    return APIResponse(data=await maintenance_status(db))


@karat_insights_router.post(
    "/karat/question-sets/maintenance",
    response_model=APIResponse[KaratMaintenanceResponse],
    summary="检查 AI 题库或修复选中的问题题组",
)
async def run_karat_maintenance(
    payload: KaratMaintenanceRequest, request: Request, background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_db), user: User = Depends(verify_karat_admin),
):
    try:
        data = await start_maintenance(db, user.id, payload)
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=409, message=str(exc))
    ip = getattr(request.state, "real_ip", request.client.host if request.client else "127.0.0.1")
    background_tasks.add_task(background_maintenance, data.task.task_id, ip, request.url.path)
    return APIResponse(data=data)


@karat_insights_router.patch(
    "/karat/question-sets/{question_set_id}",
    response_model=APIResponse[KaratAdminQuestionSetItem],
    summary="启用或禁用 Karat 题组",
)
async def update_admin_karat_question_set(
    question_set_id: int,
    payload: KaratAdminQuestionSetUpdateRequest,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await karat_admin_analytics_service.update_question_set_status(
            db=db,
            question_set_id=question_set_id,
            verification_status=payload.verification_status,
        )
        return APIResponse(message="题组状态已更新", data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except ValueError as exc:
        return APIResponse(code=409, message=str(exc))


@karat_insights_router.get(
    "/karat/sessions/{session_uid}/report",
    response_model=APIResponse[KaratEvaluationReport],
    summary="获取任意 Karat 场次的完整评估报告（用于导出 PDF / Markdown）",
)
async def get_admin_karat_session_report(
    session_uid: str,
    db: AsyncSession = Depends(get_db),
):
    try:
        report = await get_evaluation_report(db, session_uid, allow_admin=True)
        if report is None:
            return APIResponse(code=404, message="该场次尚未生成评估报告")
        return APIResponse(data=report)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))


@karat_insights_router.post(
    "/karat/sessions/{session_uid}/share",
    response_model=APIResponse[KaratShareStatusResponse],
    summary="开启或获取指定 Karat 场次的只读分享链接",
)
async def enable_admin_karat_session_share(
    session_uid: str,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await enable_session_share(db, session_uid, is_admin=True)
        return APIResponse(message="已开启公开只读分享链接", data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))
    except ValueError as exc:
        return APIResponse(code=400, message=str(exc))


@karat_insights_router.delete(
    "/karat/sessions/{session_uid}/share",
    response_model=APIResponse[KaratShareStatusResponse],
    summary="关闭并吊销指定 Karat 场次的只读分享链接",
)
async def revoke_admin_karat_session_share(
    session_uid: str,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await revoke_session_share(db, session_uid, is_admin=True)
        return APIResponse(message="已关闭分享链接", data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))


@karat_insights_router.get(
    "/karat/filter-options",
    response_model=APIResponse[KaratAdminFilterOptionsResponse],
    summary="获取 Karat 洞察页 SPM 与部门筛选项以及当前管理员档案",
)
async def get_admin_karat_filter_options(
    current_user: User = Depends(verify_karat_admin),
    db: AsyncSession = Depends(get_db),
):
    data = await get_admin_filter_options(db, current_user)
    return APIResponse(data=data)


@karat_insights_router.get(
    "/karat/users/{target_user_id}/profile",
    response_model=APIResponse[KaratAdminProfileModalResponse],
    summary="获取指定用户的 Karat 考生/SPM 档案及可选部门/上级列表",
)
async def get_admin_karat_user_profile(
    target_user_id: KaratPathId,
    current_user: User = Depends(verify_karat_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await get_admin_profile_modal_data(db, target_user_id, admin_user_id=current_user.id)
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))


@karat_insights_router.put(
    "/karat/users/{target_user_id}/profile",
    response_model=APIResponse[KaratUserProfileData],
    summary="代为补录或更新 Karat 考生档案与 SPM 归属，省略字段保留原值，传 null 清空字段",
)
async def update_admin_karat_user_profile(
    target_user_id: KaratPathId,
    payload: KaratUserProfileUpdatePayload,
    current_user: User = Depends(verify_karat_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await upsert_karat_user_profile(
            db,
            target_user_id,
            payload,
            admin_user_id=current_user.id,
        )
        return APIResponse(message="考生档案已更新", data=data)
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=400, message=str(exc))
    except LookupError as exc:
        await db.rollback()
        return APIResponse(code=404, message=str(exc))


@karat_insights_router.get(
    "/karat/exam-bans",
    response_model=APIResponse[KaratAdminExamBanAuditListResponse],
    summary="查询 Karat 当前禁考考生名单或禁考/解禁操作审计流水",
)
async def list_admin_karat_exam_bans(
    view: Literal["banned", "logs"] = Query("banned"),
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100),
    db: AsyncSession = Depends(get_db),
):
    data = await list_exam_ban_audit(db, view=view, page=page, page_size=page_size)
    return APIResponse(data=data)


@karat_insights_router.get(
    "/karat/users/{target_user_id}/exam-ban",
    response_model=APIResponse[KaratAdminUserExamBanDetailResponse],
    summary="获取指定考生的禁考状态及该考生的全部禁考/解禁操作审计记录",
)
async def get_admin_karat_user_exam_ban(
    target_user_id: KaratPathId,
    current_user: User = Depends(verify_karat_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await get_user_exam_ban_detail(db, target_user_id, actor=current_user)
        return APIResponse(data=data)
    except LookupError as exc:
        return APIResponse(code=404, message=str(exc))


@karat_insights_router.put(
    "/karat/users/{target_user_id}/exam-ban",
    response_model=APIResponse[KaratAdminUserExamBanDetailResponse],
    summary="禁止或恢复指定考生创建新的 Karat 模拟考（不影响进行中的考试，记录操作人审计日志）",
)
async def update_admin_karat_user_exam_ban(
    target_user_id: KaratPathId,
    payload: KaratAdminExamBanUpdateRequest,
    current_user: User = Depends(verify_karat_admin),
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await set_user_exam_ban(db, target_user_id, payload, actor=current_user)
        message = "已禁止该考生创建新考试" if payload.banned else "已恢复该考生的开考权限"
        return APIResponse(message=message, data=data)
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=400, message=str(exc))
    except PermissionError as exc:
        await db.rollback()
        return APIResponse(code=403, message=str(exc))
    except LookupError as exc:
        await db.rollback()
        return APIResponse(code=404, message=str(exc))


@superuser_router.get(
    "/karat/departments",
    response_model=APIResponse[list[KaratAdminDepartmentItem]],
    summary="获取 Karat 部门/公司列表",
)
async def list_admin_karat_departments(
    db: AsyncSession = Depends(get_db),
):
    data = await list_departments(db, include_inactive=True)
    return APIResponse(data=data)


@superuser_router.post(
    "/karat/departments",
    response_model=APIResponse[KaratAdminDepartmentItem],
    summary="超管创建 Karat 部门/公司",
)
async def create_admin_karat_department(
    payload: KaratAdminDepartmentCreateRequest,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await create_department(db, payload)
        return APIResponse(message="部门已创建", data=data)
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=400, message=str(exc))


@superuser_router.patch(
    "/karat/departments/{dept_id}",
    response_model=APIResponse[KaratAdminDepartmentItem],
    summary="超管更新 Karat 部门/公司",
)
async def update_admin_karat_department(
    dept_id: KaratPathId,
    payload: KaratAdminDepartmentUpdateRequest,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await update_department(db, dept_id, payload)
        return APIResponse(message="部门已更新", data=data)
    except ValueError as exc:
        await db.rollback()
        return APIResponse(code=400, message=str(exc))
    except LookupError as exc:
        await db.rollback()
        return APIResponse(code=404, message=str(exc))


@superuser_router.delete(
    "/karat/departments/{dept_id}",
    response_model=APIResponse,
    summary="超管删除 Karat 部门/公司",
)
async def delete_admin_karat_department(
    dept_id: KaratPathId,
    db: AsyncSession = Depends(get_db),
):
    try:
        data = await delete_department(db, dept_id)
        return APIResponse(message="部门已删除", data=data)
    except LookupError as exc:
        await db.rollback()
        return APIResponse(code=404, message=str(exc))


router = APIRouter(prefix="/admin", tags=["Admin"])
router.include_router(superuser_router)
router.include_router(karat_insights_router)
