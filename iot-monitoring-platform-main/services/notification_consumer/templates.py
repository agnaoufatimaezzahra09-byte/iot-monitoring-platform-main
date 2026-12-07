from html import escape


def build_email(payload):
    """Build the subject and content of an alert email."""

    device_id = str(payload["device_id"])
    alert_id = str(payload["alert_id"])
    event_id = str(payload["event_id"])
    alert_type = str(payload["alert_type"])
    severity = str(payload["severity"])
    previous_severity = str(payload["previous_severity"])
    value = payload["value"]
    threshold = payload["threshold"]
    recorded_at = str(payload["recorded_at"])

    # Determiner le type de mesure et son unite
    if alert_type == "TEMPERATURE":
        label = "Température"
        unit = "°C"
    elif alert_type == "HUMIDITY":
        label = "Humidité"
        unit = "%"
    else:
        raise ValueError("Unknown alert type")

    # Objet de l'email
    subject = (
        f"[ALERTE CRITIQUE] {label} - {device_id}"
    ).replace("\r", " ").replace("\n", " ")

    # Version texte
    text_body = f"""
ALERTE CRITIQUE - IoT Monitoring Platform

Une anomalie critique a été détectée.

Équipement : {device_id}
Identifiant alerte : {alert_id}
Type : {label}
État précédent : {previous_severity}
État actuel : {severity}
Valeur mesurée : {value} {unit}
Seuil critique : {threshold} {unit}
Date de détection : {recorded_at}
Event ID : {event_id}

Veuillez vérifier l'état de l'équipement
conformément aux procédures de sécurité.

Ce message est généré automatiquement.
"""

    # Version HTML
    html_body = f"""
    <html>
    <body style="font-family: Arial, sans-serif;
                 background-color: #f4f6f9;
                 padding: 20px;">

        <div style="max-width: 600px;
                    margin: auto;
                    background-color: white;
                    padding: 25px;
                    border-radius: 10px;">

            <h2 style="color: #17365d;">
                IoT Monitoring Platform
            </h2>

            <h3 style="color: #dc2626;">
                ALERTE CRITIQUE
            </h3>

            <p>
                Une anomalie critique a été détectée
                sur un équipement industriel.
            </p>

            <table style="width: 100%;
                          border-collapse: collapse;"
                   cellpadding="10" border="1">

                <tr>
                    <td><b>Équipement</b></td>
                    <td>{escape(device_id)}</td>
                </tr>

                <tr>
                    <td><b>Alert ID</b></td>
                    <td>{escape(alert_id)}</td>
                </tr>

                <tr>
                    <td><b>Type</b></td>
                    <td>{label}</td>
                </tr>

                <tr>
                    <td><b>État précédent</b></td>
                    <td>{escape(previous_severity)}</td>
                </tr>

                <tr>
                    <td><b>Sévérité</b></td>
                    <td style="color: #dc2626;">
                        {escape(severity)}
                    </td>
                </tr>

                <tr>
                    <td><b>Valeur mesurée</b></td>
                    <td>{escape(str(value))} {unit}</td>
                </tr>

                <tr>
                    <td><b>Seuil critique</b></td>
                    <td>{escape(str(threshold))} {unit}</td>
                </tr>

                <tr>
                    <td><b>Date de détection</b></td>
                    <td>{escape(recorded_at)}</td>
                </tr>

            </table>

            <p>
                Veuillez vérifier l'état de l'équipement
                conformément aux procédures de sécurité.
            </p>

            <hr>

            <p style="color: #64748b; font-size: 12px;">
                Notification générée automatiquement.
                <br>
                Event ID : {escape(event_id)}
            </p>

        </div>
    </body>
    </html>
    """

    return subject, text_body, html_body