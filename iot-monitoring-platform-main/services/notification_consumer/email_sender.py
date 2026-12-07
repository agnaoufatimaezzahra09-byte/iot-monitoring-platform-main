import smtplib
import ssl
from email.message import EmailMessage

from services.notification_consumer.templates import build_email


def send_email(
    payload,
    smtp_host="smtp.gmail.com",
    smtp_port=587,
    smtp_username=None,
    smtp_password=None,
    recipient=None,
    dry_run=True,
):
    """Build and send an alert notification."""

    subject, text_body, html_body = build_email(payload)

    # Mode simulation
    if dry_run:
        print("[DRY RUN] Email prepared", flush=True)
        print(f"Subject: {subject}", flush=True)
        print(
            f"Event ID: {payload['event_id']}",
            flush=True,
        )
        print("No real email sent", flush=True)

        return "SIMULATED"

    # Verification de la configuration SMTP
    if not smtp_username or not smtp_password or not recipient:
        raise ValueError("Missing SMTP configuration")

    # Creation de l'email
    message = EmailMessage()

    message["Subject"] = subject
    message["From"] = smtp_username
    message["To"] = recipient

    # Version texte
    message.set_content(text_body)

    # Version HTML
    message.add_alternative(html_body, subtype="html")

    # Configuration TLS
    context = ssl.create_default_context()

    # Connexion au serveur SMTP
    with smtplib.SMTP(
        smtp_host,
        smtp_port,
        timeout=30,
    ) as server:

        server.ehlo()

        server.starttls(context=context)

        server.ehlo()

        server.login(
            smtp_username,
            smtp_password,
        )

        refused = server.send_message(message)

        if refused:
            raise RuntimeError("SMTP recipient refused")

    print(
        f"Email accepted by SMTP: {payload['event_id']}",
        flush=True,
    )

    return "SENT"