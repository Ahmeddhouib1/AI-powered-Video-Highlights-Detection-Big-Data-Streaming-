import pandas as pd
import plotly.express as px
from dash import Dash, dcc, html
from dash.dependencies import Input, Output
import subprocess, io, os, time

# === Fonctions robustes de lecture HDFS ===

def read_hdfs_csv(hdfs_path):
    """Lire un CSV depuis HDFS (dans le conteneur hadoop-master)."""
    try:
        output = subprocess.check_output(
            f"docker exec hadoop-master hdfs dfs -cat {hdfs_path}/part-*",
            shell=True,
            text=False
        )
        csv_str = output.decode('utf-8', errors='ignore')
        df = pd.read_csv(io.StringIO(csv_str), on_bad_lines='skip')
        return df
    except Exception as e:
        print(f"❌ Erreur CSV HDFS ({hdfs_path}): {e}")
        return pd.DataFrame()


def read_hdfs_parquet_latest(hdfs_path):
    """Lire uniquement le dernier fichier Parquet HDFS (sécurisé pour gros volumes)."""
    try:
        # limiter la sortie pour éviter le Java heap overflow
        ls_output = subprocess.check_output(
            f"docker exec hadoop-master bash -c \"hdfs dfs -ls {hdfs_path} | tail -n 10\"",
            shell=True,
            text=True
        )
        parquet_files = [line.split()[-1] for line in ls_output.splitlines() if line.strip().endswith(".parquet")]
        if not parquet_files:
            print(f"⚠️ Aucun fichier Parquet trouvé dans {hdfs_path}")
            return pd.DataFrame()

        latest_file = parquet_files[-1]
        tmp_file = f"/tmp/latest_{os.path.basename(latest_file)}"

        subprocess.run(f"docker exec hadoop-master hdfs dfs -cat {latest_file} > {tmp_file}", shell=True)
        df = pd.read_parquet(tmp_file)
        print(f"✅ Lecture du fichier {latest_file} ({len(df)} lignes)")
        return df
    except Exception as e:
        print(f"❌ Erreur Parquet HDFS ({hdfs_path}): {e}")
        return pd.DataFrame()


# === Créer l'application Dash ===

app = Dash(__name__)
app.title = "🎥 Tableau de bord - Analyse Vidéo Streaming"

app.layout = html.Div([
    html.H1("📊 Tableau de bord d'analyse vidéo (temps réel)", style={'textAlign': 'center'}),

    html.Div(id="last-update", style={'textAlign': 'center', 'margin': '10px', 'fontWeight': 'bold'}),

    html.H2("📈 Actions les plus fréquentes"),
    dcc.Graph(id="actions-graph"),

    html.H2("🔥 Vidéos les plus populaires"),
    dcc.Graph(id="videos-graph"),

    html.H2("⚡ Moments forts (stream live)"),
    dcc.Dropdown(id="video-dropdown", placeholder="Sélectionner une vidéo", style={'width': '50%', 'margin': 'auto'}),
    dcc.Graph(id="highlights-graph"),
    html.Pre(id="highlights-table", style={'whiteSpace': 'pre-wrap', 'backgroundColor': '#f9f9f9',
                                           'padding': 10, 'borderRadius': 8, 'margin': '20px'}),

    # rafraîchissement toutes les 10 secondes
    dcc.Interval(id='interval-component', interval=10 * 1000, n_intervals=0)
])


# === Callback principal (multi-sorties corrigées) ===

@app.callback(
    [
        Output("actions-graph", "figure"),
        Output("videos-graph", "figure"),
        Output("video-dropdown", "options"),
        Output("highlights-graph", "figure"),
        Output("highlights-table", "children"),
        Output("last-update", "children"),
    ],
    [Input("video-dropdown", "value"),
     Input("interval-component", "n_intervals")]
)
def update_dashboard(selected_video, n_intervals):
    print(f"🔁 Rafraîchissement #{n_intervals}")

    # lire les données
    actions_df = read_hdfs_csv("/results/actions_stats")
    videos_df = read_hdfs_csv("/results/video_stats")
    highlights_df = read_hdfs_parquet_latest("/results/highlights_streaming")

    # === Graph 1 : Actions ===
    if not actions_df.empty:
        x_col = "event_type" if "event_type" in actions_df.columns else actions_df.columns[0]
        y_col = "nombre" if "nombre" in actions_df.columns else actions_df.columns[1]
        actions_fig = px.bar(actions_df, x=x_col, y=y_col, color=x_col, title="Nombre d'interactions par type d'action")
    else:
        actions_fig = px.bar(title="Aucune donnée d'actions disponible")

    # === Graph 2 : Vidéos ===
    if not videos_df.empty:
        x_col = "video_id" if "video_id" in videos_df.columns else videos_df.columns[0]
        y_col = "interactions" if "interactions" in videos_df.columns else videos_df.columns[1]
        videos_fig = px.bar(videos_df.head(10), x=x_col, y=y_col, color=x_col, title="Top 10 des vidéos les plus populaires")
    else:
        videos_fig = px.bar(title="Aucune donnée de vidéos disponible")

    # === Dropdown ===
    dropdown_options = []
    if not highlights_df.empty and "video_id" in highlights_df.columns:
        dropdown_options = [{"label": vid, "value": vid} for vid in highlights_df["video_id"].unique()]

    # === Graph 3 : Highlights ===
    if selected_video and not highlights_df.empty:
        df_video = highlights_df[highlights_df["video_id"] == selected_video]
        y_col = "interest_score" if "interest_score" in df_video.columns else df_video.columns[1]
        x_col = "window.start" if "window.start" in df_video.columns else df_video.columns[0]
        highlights_fig = px.bar(df_video, x=x_col, y=y_col, color="video_id",
                                title=f"Moments forts – Vidéo {selected_video}")
        table_text = df_video.tail(5).to_markdown(index=False)
    else:
        highlights_fig = px.bar(title="Aucun moment fort disponible")
        table_text = "En attente de nouvelles données live."

    now = time.strftime("%H:%M:%S")
    last_update = f"🕒 Dernière mise à jour : {now}"

    return actions_fig, videos_fig, dropdown_options, highlights_fig, table_text, last_update


# === Lancer le serveur ===

if __name__ == "__main__":
    app.run(host="0.0.0.0", port=8050, debug=False)

