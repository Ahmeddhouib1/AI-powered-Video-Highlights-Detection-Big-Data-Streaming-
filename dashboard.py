import pandas as pd
import plotly.express as px
from dash import Dash, dcc, html
from dash.dependencies import Input, Output
from kafka import KafkaConsumer
import json

# =========================================================
# 🔹 Fonction pour lire les derniers messages du topic Kafka
# =========================================================
def read_kafka_highlights(topic="video_highlights", max_messages=50):
    try:
        consumer = KafkaConsumer(
            topic,
            bootstrap_servers="172.18.0.2:9092",
            value_deserializer=lambda x: json.loads(x.decode('utf-8')),
            auto_offset_reset="latest",
            consumer_timeout_ms=1000
        )

        data = []
        for msg in consumer:
            data.append(msg.value)
            if len(data) >= max_messages:
                break
        consumer.close()
        return pd.DataFrame(data)
    except Exception as e:
        print(f"❌ Erreur de lecture depuis Kafka ({topic}) : {e}")
        return pd.DataFrame(columns=["video_id", "interest_score"])

# =========================================================
# 🔹 Création de l'application Dash
# =========================================================
app = Dash(__name__)
app.title = "🎥 Dashboard Temps Réel - Vidéo Streaming"

app.layout = html.Div([
    html.H1("📊 Tableau de bord d'analyse vidéo (temps réel)", style={'textAlign': 'center'}),

    html.H2("⚡ Moments forts (Kafka - temps réel)"),
    dcc.Dropdown(id="video-dropdown", placeholder="Sélectionner une vidéo"),
    dcc.Graph(id="highlights-graph"),
    html.Pre(id="highlights-table"),

    html.Hr(),
    html.P("Mise à jour automatique toutes les 5 secondes ⏱️", style={'textAlign': 'center'}),

    # Mise à jour automatique
    dcc.Interval(id='interval-component', interval=5*1000, n_intervals=0)
])

# =========================================================
# 🔹 Callback principal
# =========================================================
@app.callback(
    Output("video-dropdown", "options"),
    Output("highlights-graph", "figure"),
    Output("highlights-table", "children"),
    Input("video-dropdown", "value"),
    Input("interval-component", "n_intervals")
)
def update_dashboard(selected_video, n_intervals):
    highlights_df = read_kafka_highlights("video_highlights")

    if highlights_df.empty:
        empty_fig = px.bar(title="Aucune donnée reçue depuis Kafka")
        return [], empty_fig, "Aucune donnée reçue."

    # 🔹 Nettoyage du DataFrame (colonnes importantes)
    if "video_id" not in highlights_df.columns or "interest_score" not in highlights_df.columns:
        empty_fig = px.bar(title="Format de message inattendu depuis Kafka")
        return [], empty_fig, highlights_df.head().to_markdown()

    # 🔹 Liste déroulante
    dropdown_options = [{"label": vid, "value": vid} for vid in highlights_df["video_id"].unique()]

    # 🔹 Si une vidéo est sélectionnée, filtrer
    if selected_video:
        df_video = highlights_df[highlights_df["video_id"] == selected_video]
    else:
        df_video = highlights_df

    # 🔹 Graphique
    fig = px.bar(
        df_video,
        x="video_id",
        y="interest_score",
        color="video_id",
        title="Scores d'intérêt en temps réel (Kafka)"
    )

    table_text = df_video.to_markdown(index=False)
    return dropdown_options, fig, table_text

# =========================================================
# 🔹 Lancer le serveur Dash
# =========================================================
if __name__ == "__main__":
    print("🚀 Dashboard Kafka temps réel lancé sur http://localhost:8050")
    app.run(host='0.0.0.0', port=8050, debug=False)

