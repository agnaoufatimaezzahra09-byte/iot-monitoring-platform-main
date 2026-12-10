import html

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import psycopg
import streamlit as st

from psycopg.rows import dict_row
from shared.config import load_settings


# ==========================================
# CONFIGURATION
# ==========================================

settings = load_settings()

st.set_page_config(
    page_title="Smart Factory | Industrial IoT",
    page_icon="🏭",
    layout="wide",
    initial_sidebar_state="expanded"
)

BG = "#0B1120"
PANEL = "#151F30"
BORDER = "#263449"
BLUE = "#38BDF8"
ORANGE = "#FB923C"
CYAN = "#22D3EE"
GREEN = "#34D399"
RED = "#F87171"
YELLOW = "#FBBF24"
MUTED = "#94A3B8"

COLORS = [
    BLUE, ORANGE, GREEN,
    "#A78BFA", YELLOW, "#F472B6"
]


# ==========================================
# INDUSTRIAL DARK DESIGN
# ==========================================

st.html("""
<style>

.stApp {
    background: #0B1120;
    color: #F1F5F9;
}

[data-testid="stHeader"] {
    background: #0B1120;
}

.block-container {
    padding-top: 2rem;
    padding-bottom: 1rem;
    max-width: 1700px;
}

[data-testid="stSidebar"] {
    background: #101827;
    border-right: 1px solid #263449;
}

[data-testid="stSidebar"] [data-testid="stVerticalBlock"] {
    gap: 0.6rem;
}

.brand {
    padding: 12px 4px;
}

.brand-name {
    color: #38BDF8;
    font-size: 24px;
    font-weight: 800;
    letter-spacing: 1px;
}

.brand-description {
    color: #94A3B8;
    font-size: 11px;
    letter-spacing: 1.5px;
}

.section-label {
    color: #94A3B8;
    font-size: 11px;
    font-weight: 700;
    letter-spacing: 1.5px;
    margin-top: 12px;
    margin-bottom: 5px;
}

[data-testid="stSidebar"] button {
    border-radius: 8px;
    min-height: 42px;
}

[data-testid="stSidebar"] button[kind="primary"] {
    background: #15354B;
    border: 1px solid #38BDF8;
    color: #38BDF8;
}

.main-header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    flex-wrap: wrap;
    gap: 10px;
    padding: 20px;
    background: linear-gradient(120deg,#151F30,#102D40);
    border: 1px solid #263449;
    border-radius: 12px;
}

.main-title {
    font-size: 25px;
    font-weight: 800;
    color: #F1F5F9;
}

.main-subtitle {
    color: #94A3B8;
    font-size: 12px;
    margin-top: 5px;
}

.connection {
    color: #34D399;
    font-size: 12px;
}

.kpi-card {
    background: #151F30;
    border: 1px solid #263449;
    border-radius: 12px;
    padding: 15px;
    min-height: 135px;
}

.kpi-label {
    font-size: 12px;
    color: #94A3B8;
}

.kpi-value {
    font-size: clamp(20px, 2vw, 32px);
    font-weight: 800;
    margin-top: 12px;
}

.kpi-footer {
    font-size: 10px;
    color: #94A3B8;
    margin-top: 12px;
}

.device-card {
    background: #151F30;
    border: 1px solid #263449;
    border-radius: 12px;
    padding: 12px;
    min-height: 165px;
}

.device-name {
    font-size: 13px;
    font-weight: 700;
    color: #F1F5F9;
    overflow-wrap: anywhere;
}

.device-status {
    font-size: 10px;
    margin-top: 5px;
}

.device-temperature {
    font-size: 24px;
    font-weight: 800;
    color: #FB923C;
    margin-top: 12px;
}

.device-humidity {
    font-size: 18px;
    font-weight: 600;
    color: #22D3EE;
}

.device-time {
    font-size: 10px;
    color: #94A3B8;
    margin-top: 10px;
}

.tech-item {
    display: inline-block;
    background: #151F30;
    border: 1px solid #263449;
    color: #94A3B8;
    border-radius: 6px;
    padding: 6px 9px;
    margin: 3px;
    font-size: 11px;
}

h1, h2, h3 {
    color: #F1F5F9 !important;
}

footer {
    visibility: hidden;
}

</style>
""")


# ==========================================
# DATABASE CONNECTION
# ==========================================

def read_data(query, params=()):

    with psycopg.connect(
        settings.postgres_dsn,
        row_factory=dict_row,
        connect_timeout=5
    ) as connection:

        cursor = connection.execute(query, params)
        rows = cursor.fetchall()
        columns = [column.name for column in cursor.description]

    return pd.DataFrame(rows, columns=columns)


# ==========================================
# SIDEBAR NAVIGATION
# ==========================================

if "page" not in st.session_state:
    st.session_state.page = "Overview"


def change_page(page):
    st.session_state.page = page


with st.sidebar:

    st.html("""
        <div class="brand">
            <div class="brand-name">SMART FACTORY</div>
            <div class="brand-description">
                INDUSTRIAL IoT PLATFORM
            </div>
        </div>
    """)

    st.html('<div class="section-label">WORKSPACE</div>')

    pages = {
        "Overview": "dashboard",
        "Devices": "precision_manufacturing",
        "Alerts": "warning",
        "Notifications": "notifications",
        "History & Analytics": "monitoring"
    }

    for page_name, icon in pages.items():

        st.button(
            page_name,
            icon=f":material/{icon}:",
            key=f"nav_{page_name}",
            type=(
                "primary"
                if st.session_state.page == page_name
                else "secondary"
            ),
            use_container_width=True,
            on_click=change_page,
            args=(page_name,)
        )

    st.divider()

    st.html("""
        <div class="section-label">
            MONITORING FILTERS
        </div>
    """)

    try:

        devices = read_data("""
            SELECT DISTINCT device_id
            FROM telemetry
            WHERE device_id IN ('convoyeur-01', 'convoyeur-02', 'convoyeur-03')
            ORDER BY device_id
        """)

    except psycopg.Error:
        st.error("PostgreSQL connection unavailable.")
        st.stop()

    selected_device = st.selectbox(
        "Equipment",
        ["All devices"] + devices["device_id"].tolist()
    )

    period = st.selectbox(
        "Time range",
        [
            "All history",
            "Last hour",
            "Last 24 hours",
            "Last 7 days"
        ]
    )

    row_limit = st.slider(
        "Maximum measurements",
        min_value=50,
        max_value=5000,
        value=500,
        step=50
    )

    auto_refresh = st.toggle(
        "Automatic refresh",
        value=True
    )

    st.button(
        "Refresh data",
        icon=":material/refresh:",
        use_container_width=True
    )

    st.divider()

    st.html("""
        <div class="section-label">TECHNOLOGY STACK</div>
        <span class="tech-item">Apache Kafka</span>
        <span class="tech-item">PostgreSQL</span>
        <span class="tech-item">FastAPI</span>
        <span class="tech-item">Streamlit</span>
    """)

    st.caption("Smart Factory · Version 2.0")


# ==========================================
# TELEMETRY QUERIES
# ==========================================

def load_telemetry():

    conditions = [
        "device_id IN ('convoyeur-01', 'convoyeur-02', 'convoyeur-03')"
    ]
    params = []

    if selected_device != "All devices":
        conditions.append("device_id = %s")
        params.append(selected_device)

    periods = {
        "Last hour": 60,
        "Last 24 hours": 1440,
        "Last 7 days": 10080
    }

    if period in periods:

        conditions.append(
            "received_at >= NOW() - "
            "(%s * INTERVAL '1 minute')"
        )

        params.append(periods[period])

    where = (
        "WHERE " + " AND ".join(conditions)
        if conditions else ""
    )

    params.append(row_limit)

    return read_data(f"""
        SELECT
            device_id,
            temperature,
            humidity,
            recorded_at,
            ingested_at,
            received_at
        FROM telemetry
        {where}
        ORDER BY received_at DESC, id DESC
        LIMIT %s
    """, tuple(params))


def load_latest_devices():

    return read_data("""
        SELECT DISTINCT ON (device_id)
            device_id,
            temperature,
            humidity,
            recorded_at,
            received_at
        FROM telemetry
        WHERE device_id IN ('convoyeur-01', 'convoyeur-02', 'convoyeur-03')
        ORDER BY device_id, received_at DESC, id DESC
    """)


# ==========================================
# ALERT QUERIES
# ==========================================

def load_alerts(active_only=False):

    conditions = [
        "device_id IN ('convoyeur-01', 'convoyeur-02', 'convoyeur-03')"
    ]
    params = []

    if active_only:
        conditions.append("status = 'ACTIVE'")

    if selected_device != "All devices":
        conditions.append("device_id = %s")
        params.append(selected_device)

    where = (
        "WHERE " + " AND ".join(conditions)
        if conditions else ""
    )

    limit = "" if active_only else "LIMIT 1000"

    return read_data(f"""
        SELECT
            id,
            device_id,
            alert_type,
            severity,
            value,
            threshold,
            message,
            status,
            created_at,
            resolved_at
        FROM alerts
        {where}
        ORDER BY created_at DESC
        {limit}
    """, tuple(params))


# ==========================================
# NOTIFICATION QUERIES
# ==========================================

def load_notifications():

    conditions = [
        "a.device_id IN ('convoyeur-01', 'convoyeur-02', 'convoyeur-03')"
    ]
    params = []

    if selected_device != "All devices":
        conditions.append("a.device_id = %s")
        params.append(selected_device)

    where = (
        "WHERE " + " AND ".join(conditions)
        if conditions else ""
    )

    return read_data(f"""
        SELECT
            n.event_id::text AS event_id,
            a.device_id,
            n.status,
            n.attempts,
            n.last_error,
            n.created_at,
            n.sent_at
        FROM notification_history n
        LEFT JOIN notification_outbox o
            ON n.event_id = o.event_id
        LEFT JOIN alerts a
            ON o.alert_id = a.id
        {where}
        ORDER BY n.created_at DESC
        LIMIT 1000
    """, tuple(params))


# ==========================================
# HEADER COMPONENT
# ==========================================

def render_header(title, subtitle):

    st.html(f"""
        <div class="main-header">
            <div>
                <div class="main-title">
                    {html.escape(title)}
                </div>
                <div class="main-subtitle">
                    {html.escape(subtitle)}
                </div>
            </div>
            <div class="connection">
                ● PostgreSQL connected
            </div>
        </div>
    """)


# ==========================================
# KPI COMPONENT
# ==========================================

def kpi_card(label, value, color, footer):

    st.html(f"""
        <div class="kpi-card"
             style="border-top:3px solid {color}">

            <div class="kpi-label">
                {html.escape(label)}
            </div>

            <div class="kpi-value" style="color:{color}">
                {html.escape(str(value))}
            </div>

            <div class="kpi-footer">
                {html.escape(footer)}
            </div>

        </div>
    """)


# ==========================================
# DEVICE STATUS
# ==========================================

def get_device_status(device_id, alerts):

    if alerts is None:
        return "Unknown", MUTED

    matching = alerts[
        alerts["device_id"] == device_id
    ]

    if matching.empty:
        return "No active alert", MUTED

    if (matching["severity"] == "CRITICAL").any():
        return "Critical", RED

    return "Warning", YELLOW


# ==========================================
# DEVICE CARD
# ==========================================

def render_device_card(device, alerts):

    status, color = get_device_status(
        device["device_id"],
        alerts
    )

    name = html.escape(str(device["device_id"]))

    timestamp = pd.to_datetime(
        device["recorded_at"],
        utc=True
    ).strftime("%d/%m %H:%M:%S UTC")

    st.html(f"""
        <div class="device-card"
             style="border-top:2px solid {color}">

            <div class="device-name">
                {name}
            </div>

            <div class="device-status"
                 style="color:{color}">
                ● {status}
            </div>

            <div class="device-temperature">
                {device["temperature"]:.1f} °C
            </div>

            <div class="device-humidity">
                {device["humidity"]:.1f} %
            </div>

            <div class="device-time">
                Last: {timestamp}
            </div>

        </div>
    """)


# ==========================================
# DYNAMIC INDUSTRIAL PRODUCTION LINE
# ==========================================

def render_production_line(latest, alerts):

    if latest.empty:
        st.info("No equipment data available.")
        return

    # Display equipment in groups of five.
    for start in range(0, len(latest), 5):

        group = latest.iloc[start:start + 5]
        count = len(group)

        fig = go.Figure()

        # Main conveyor belt
        fig.add_shape(
            type="rect",
            x0=-0.45,
            x1=count - 0.55,
            y0=1.0,
            y1=1.55,
            fillcolor="#334155",
            line=dict(
                color="#64748B",
                width=2
            )
        )

        # Conveyor rollers
        for i in range(count * 8):

            x = -0.40 + i * 0.12

            fig.add_shape(
                type="rect",
                x0=x,
                x1=x + 0.06,
                y0=1.08,
                y1=1.47,
                fillcolor="#64748B",
                line=dict(width=0)
            )

        for i, (_, device) in enumerate(
            group.iterrows()
        ):

            status, color = get_device_status(
                device["device_id"],
                alerts
            )

            name = html.escape(
                str(device["device_id"])
            )

            temp = float(device["temperature"])
            humidity = float(device["humidity"])

            # Motor enclosure
            fig.add_shape(
                type="rect",
                x0=i - 0.28,
                x1=i + 0.28,
                y0=1.75,
                y1=2.60,
                fillcolor="#1E293B",
                line=dict(
                    color=color,
                    width=2
                )
            )

            # Motor symbol
            fig.add_shape(
                type="circle",
                x0=i - 0.13,
                x1=i + 0.13,
                y0=1.94,
                y1=2.41,
                fillcolor=BG,
                line=dict(
                    color=BLUE,
                    width=2
                )
            )

            fig.add_annotation(
                x=i,
                y=2.175,
                text="<b>M</b>",
                showarrow=False,
                font=dict(
                    size=18,
                    color=BLUE
                )
            )

            # Connection to conveyor
            fig.add_shape(
                type="line",
                x0=i,
                x1=i,
                y0=1.55,
                y1=1.75,
                line=dict(
                    color=MUTED,
                    width=3
                )
            )

            # Status indicator
            fig.add_trace(go.Scatter(
                x=[i + 0.20],
                y=[2.46],
                mode="markers",
                marker=dict(
                    size=9,
                    color=color
                ),
                text=[f"{name}: {status}"],
                hovertemplate="%{text}<extra></extra>",
                showlegend=False
            ))

            # Equipment name
            fig.add_annotation(
                x=i,
                y=0.75,
                text=f"<b>{name}</b>",
                showarrow=False,
                font=dict(
                    size=11,
                    color="#F1F5F9"
                )
            )

            # Temperature
            fig.add_annotation(
                x=i,
                y=0.43,
                text=f"<b>{temp:.1f} °C</b>",
                showarrow=False,
                font=dict(
                    size=16,
                    color=ORANGE
                )
            )

            # Humidity
            fig.add_annotation(
                x=i,
                y=0.13,
                text=f"{humidity:.1f} %",
                showarrow=False,
                font=dict(
                    size=13,
                    color=CYAN
                )
            )

        fig.update_layout(
            paper_bgcolor=PANEL,
            plot_bgcolor=PANEL,
            height=270,
            margin=dict(
                l=15,
                r=15,
                t=15,
                b=15
            ),
            showlegend=False,
            dragmode=False,
            xaxis=dict(
                visible=False,
                range=[-0.6, count - 0.4],
                fixedrange=True
            ),
            yaxis=dict(
                visible=False,
                range=[-0.1, 2.9],
                fixedrange=True
            )
        )

        st.plotly_chart(
            fig,
            use_container_width=True,
            config={
                "displayModeBar": False,
                "displaylogo": False
            },
            key=f"production_line_{start}"
        )

    st.caption(
        "Schematic production line · "
        "Latest stored measurements · "
        "Not a physical factory layout"
    )


# ==========================================
# CHART DESIGN
# ==========================================

def style_chart(fig, height=340):

    fig.update_layout(
        template="plotly_dark",
        paper_bgcolor=PANEL,
        plot_bgcolor=PANEL,
        font=dict(
            color="#CBD5E1",
            size=11
        ),
        height=height,
        margin=dict(
            l=35,
            r=20,
            t=55,
            b=80
        ),
        legend=dict(
            orientation="h",
            yanchor="top",
            y=-0.25,
            x=0,
            title_text=""
        ),
        hovermode="x unified"
    )

    fig.update_xaxes(
        gridcolor=BORDER,
        title_text="",
        tickformat="%H:%M:%S"
    )

    fig.update_yaxes(
        gridcolor=BORDER,
        zeroline=False
    )

    return fig


def telemetry_chart(data, column, title, unit):

    ordered = data.sort_values("recorded_at")

    fig = px.line(
        ordered,
        x="recorded_at",
        y=column,
        color="device_id",
        title=title,
        color_discrete_sequence=COLORS,
        labels={
            "recorded_at": "Time",
            column: unit,
            "device_id": "Equipment"
        }
    )

    fig.update_traces(
        line=dict(width=2.5),
        mode="lines+markers",
        marker=dict(size=4)
    )

    return style_chart(fig)


# ==========================================
# GAUGE COMPONENT
# ==========================================

def create_gauge(value, title, unit, color, maximum):

    value = float(value)

    fig = go.Figure(go.Indicator(
        mode="gauge+number",
        value=value,
        number=dict(
            suffix=unit,
            font=dict(
                size=32,
                color=color
            )
        ),
        title=dict(text=title),
        gauge=dict(
            axis=dict(
                range=[
                    min(0, value),
                    max(maximum, value)
                ]
            ),
            bar=dict(color=color),
            bgcolor=BORDER,
            borderwidth=0
        )
    ))

    fig.update_layout(
        paper_bgcolor=PANEL,
        font=dict(color="#CBD5E1"),
        height=240,
        margin=dict(
            l=25,
            r=25,
            t=50,
            b=20
        )
    )

    return fig


# ==========================================
# MAIN DASHBOARD
# ==========================================

@st.fragment(run_every=5 if auto_refresh else None)
def render_dashboard():

    page = st.session_state.page

    try:

        telemetry = load_telemetry()
        latest = load_latest_devices()

    except psycopg.Error:
        st.error("Unable to read PostgreSQL telemetry.")
        return

    try:
        active_alerts = load_alerts(active_only=True)

    except psycopg.Error:
        active_alerts = None

    if selected_device != "All devices":

        latest = latest[
            latest["device_id"] == selected_device
        ]

    # ======================================
    # PAGE 1: OVERVIEW
    # ======================================

    if page == "Overview":

        render_header(
            "Industrial Overview",
            "Smart Factory / Conveyor Monitoring System"
        )

        st.html("""
            <div class="section-label">
                MONITORING SUMMARY
            </div>
        """)

        avg_temp = (
            f"{latest['temperature'].mean():.1f} °C"
            if not latest.empty else "N/A"
        )

        avg_humidity = (
            f"{latest['humidity'].mean():.1f} %"
            if not latest.empty else "N/A"
        )

        alert_count = (
            len(active_alerts)
            if active_alerts is not None else "N/A"
        )

        c1, c2, c3, c4 = st.columns(4)

        with c1:

            kpi_card(
                "Monitored devices",
                f"{len(latest):02d}",
                BLUE,
                "Selected equipment"
            )

        with c2:

            kpi_card(
                "Average temperature",
                avg_temp,
                ORANGE,
                "Latest device readings"
            )

        with c3:

            kpi_card(
                "Average humidity",
                avg_humidity,
                CYAN,
                "Latest device readings"
            )

        with c4:

            alert_color = MUTED

            if active_alerts is not None:

                if (
                    active_alerts["severity"]
                    == "CRITICAL"
                ).any():

                    alert_color = RED

                elif not active_alerts.empty:
                    alert_color = YELLOW

            kpi_card(
                "Active alerts",
                alert_count,
                alert_color,
                "Recorded in database"
            )

        st.subheader("Production Line Supervision")

        render_production_line(
            latest,
            active_alerts
        )

        st.subheader("Equipment Overview")

        if latest.empty:
            st.info("No equipment data available.")

        else:

            for start in range(0, len(latest), 5):

                group = latest.iloc[start:start + 5]

                columns = st.columns(len(group))

                for column, (_, device) in zip(
                    columns,
                    group.iterrows()
                ):

                    with column:
                        render_device_card(
                            device,
                            active_alerts
                        )

        st.subheader("Telemetry Analytics")

        if telemetry.empty:

            st.info(
                "No measurements for selected filters."
            )

        else:

            left, right = st.columns(2)

            with left:

                st.plotly_chart(
                    telemetry_chart(
                        telemetry,
                        "temperature",
                        "Temperature Trends",
                        "Temperature (°C)"
                    ),
                    use_container_width=True,
                    config={"displaylogo": False},
                    key="overview_temperature"
                )

            with right:

                st.plotly_chart(
                    telemetry_chart(
                        telemetry,
                        "humidity",
                        "Humidity Trends",
                        "Humidity (%)"
                    ),
                    use_container_width=True,
                    config={"displaylogo": False},
                    key="overview_humidity"
                )

        st.subheader("Active Alerts")

        if active_alerts is None:

            st.warning("Alert data unavailable.")

        elif active_alerts.empty:

            st.info(
                "No active alerts recorded. "
                "Alert consumer health is not verified."
            )

        else:

            st.dataframe(
                active_alerts[[
                    "device_id",
                    "alert_type",
                    "severity",
                    "value",
                    "threshold",
                    "message",
                    "created_at"
                ]],
                hide_index=True,
                use_container_width=True
            )

    # ======================================
    # PAGE 2: DEVICES
    # ======================================

    elif page == "Devices":

        render_header(
            "Equipment Monitoring",
            "Individual conveyor sensor measurements"
        )

        if latest.empty:
            st.info("No equipment data available.")

        for _, device in latest.iterrows():

            device_id = str(device["device_id"])

            with st.container(border=True):

                st.subheader(device_id)

                status, color = get_device_status(
                    device_id,
                    active_alerts
                )

                st.html(f"""
                    <span style="color:{color}">
                        ● {status}
                    </span>
                """)

                left, right = st.columns(2)

                with left:

                    st.plotly_chart(
                        create_gauge(
                            device["temperature"],
                            "Motor Temperature",
                            " °C",
                            ORANGE,
                            120
                        ),
                        use_container_width=True,
                        config={"displaylogo": False},
                        key=f"temperature_{device_id}"
                    )

                with right:

                    st.plotly_chart(
                        create_gauge(
                            device["humidity"],
                            "Humidity",
                            " %",
                            CYAN,
                            100
                        ),
                        use_container_width=True,
                        config={"displaylogo": False},
                        key=f"humidity_{device_id}"
                    )

                timestamp = pd.to_datetime(
                    device["recorded_at"],
                    utc=True
                ).strftime("%d/%m/%Y %H:%M:%S UTC")

                st.caption(
                    f"Last measurement: {timestamp}"
                )

        st.caption(
            "Gauge ranges are visual scales, "
            "not alert thresholds."
        )

    # ======================================
    # PAGE 3: ALERTS
    # ======================================

    elif page == "Alerts":

        render_header(
            "Alert Management",
            "Industrial anomaly monitoring"
        )

        try:
            alerts = load_alerts()

        except psycopg.Error:
            st.warning("Alert table unavailable.")
            return

        critical_count = (
            int(
                (active_alerts["severity"]
                 == "CRITICAL").sum()
            )
            if active_alerts is not None else "N/A"
        )

        c1, c2, c3 = st.columns(3)

        with c1:

            kpi_card(
                "Active alerts",
                len(active_alerts)
                if active_alerts is not None else "N/A",
                YELLOW,
                "Currently recorded"
            )

        with c2:

            kpi_card(
                "Critical alerts",
                critical_count,
                RED,
                "Active critical events"
            )

        with c3:

            kpi_card(
                "Resolved alerts",
                int(
                    (alerts["status"]
                     == "RESOLVED").sum()
                ),
                GREEN,
                "Recent 1,000 records"
            )

        st.subheader("Alert History")

        left, right = st.columns(2)

        with left:

            severity = st.selectbox(
                "Severity",
                ["All", "WARNING", "CRITICAL"],
                key="severity_filter"
            )

        with right:

            status = st.selectbox(
                "Alert status",
                ["All", "ACTIVE", "RESOLVED"],
                key="status_filter"
            )

        if severity != "All":

            alerts = alerts[
                alerts["severity"] == severity
            ]

        if status != "All":

            alerts = alerts[
                alerts["status"] == status
            ]

        if alerts.empty:

            st.info("No matching alerts recorded.")

        else:

            st.dataframe(
                alerts,
                hide_index=True,
                use_container_width=True
            )

            st.download_button(
                "Export alerts CSV",
                data=alerts.to_csv(index=False),
                file_name="iot_alerts.csv",
                mime="text/csv",
                icon=":material/download:"
            )

    # ======================================
    # PAGE 4: NOTIFICATIONS
    # ======================================

    elif page == "Notifications":

        render_header(
            "Notification Center",
            "Email delivery and event tracking"
        )

        try:
            notifications = load_notifications()

        except psycopg.Error:
            st.warning("Notification data unavailable.")
            return

        columns = st.columns(3)

        for column, status, color in zip(
            columns,
            ["SENT", "PENDING", "FAILED"],
            [GREEN, YELLOW, RED]
        ):

            with column:

                kpi_card(
                    status.title(),
                    int(
                        (notifications["status"]
                         == status).sum()
                    ),
                    color,
                    "Recent notification records"
                )

        st.subheader("Notification History")

        notification_status = st.selectbox(
            "Delivery status",
            ["All", "SENT", "PENDING", "FAILED"],
            key="notification_filter"
        )

        if notification_status != "All":

            notifications = notifications[
                notifications["status"]
                == notification_status
            ]

        if notifications.empty:

            st.info("No matching notifications recorded.")

        else:

            st.dataframe(
                notifications,
                hide_index=True,
                use_container_width=True
            )

            st.download_button(
                "Export notifications CSV",
                data=notifications.to_csv(index=False),
                file_name="iot_notifications.csv",
                mime="text/csv",
                icon=":material/download:"
            )

    # ======================================
    # PAGE 5: HISTORY & ANALYTICS
    # ======================================

    elif page == "History & Analytics":

        render_header(
            "History & Analytics",
            "Historical telemetry and data export"
        )

        if telemetry.empty:

            st.info(
                "No measurements for selected filters."
            )

            return

        c1, c2, c3 = st.columns(3)

        with c1:

            kpi_card(
                "Measurements",
                len(telemetry),
                BLUE,
                "Filtered records"
            )

        with c2:

            kpi_card(
                "Maximum temperature",
                f"{telemetry['temperature'].max():.1f} °C",
                ORANGE,
                "Selected measurements"
            )

        with c3:

            kpi_card(
                "Maximum humidity",
                f"{telemetry['humidity'].max():.1f} %",
                CYAN,
                "Selected measurements"
            )

        st.subheader("Historical Trends")

        st.plotly_chart(
            telemetry_chart(
                telemetry,
                "temperature",
                "Temperature History",
                "Temperature (°C)"
            ),
            use_container_width=True,
            config={"displaylogo": False},
            key="history_temperature"
        )

        st.plotly_chart(
            telemetry_chart(
                telemetry,
                "humidity",
                "Humidity History",
                "Humidity (%)"
            ),
            use_container_width=True,
            config={"displaylogo": False},
            key="history_humidity"
        )

        st.subheader("Equipment Statistics")

        statistics = telemetry.groupby(
            "device_id"
        ).agg(
            measurements=("temperature", "count"),
            average_temperature=("temperature", "mean"),
            maximum_temperature=("temperature", "max"),
            average_humidity=("humidity", "mean"),
            maximum_humidity=("humidity", "max")
        ).reset_index()

        st.dataframe(
            statistics.round(2),
            hide_index=True,
            use_container_width=True
        )

        st.subheader("Telemetry Records")

        st.dataframe(
            telemetry,
            hide_index=True,
            use_container_width=True
        )

        st.download_button(
            "Export telemetry CSV",
            data=telemetry.to_csv(index=False),
            file_name="iot_telemetry_history.csv",
            mime="text/csv",
            icon=":material/download:"
        )

    # ======================================
    # FOOTER
    # ======================================

    st.divider()

    st.caption(
        "SMART FACTORY · Industrial IoT Platform · "
        "Kafka / PostgreSQL / FastAPI / Streamlit"
    )

    st.caption(
        "Time range and measurement limit apply to "
        "telemetry history. Equipment KPIs use the "
        "latest stored readings."
    )


render_dashboard()
