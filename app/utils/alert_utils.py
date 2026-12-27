import logging
import smtplib
from email.mime.text import MIMEText
from app.core.config import settings


logger = logging.getLogger(__name__)


def send_email_alert(content: str, *, subject: str = "🚨 SHL App 后端服务异常报警") -> bool:
    """同步发送到管理员的告警邮箱，默认沿用后端异常报警标题。"""
    sender = settings.sender_email
    password = settings.sender_password
    if not sender or not password:
        logger.error("未配置 SENDER_EMAIL 或 SENDER_PASSWORD，跳过发送 %s", subject)
        return False

    try:
        msg = MIMEText(content, "plain", "utf-8")
        msg["Subject"] = subject
        msg["From"] = sender
        msg["To"] = sender

        with smtplib.SMTP_SSL(settings.smtp_server, settings.smtp_port, timeout=10) as server:
            server.login(sender, password)
            server.sendmail(sender, [sender], msg.as_string())
        logger.info("管理员邮件已发送成功 %s", subject)
        return True
    except Exception:
        logger.exception("管理员邮件发送失败 %s", subject)
        return False
