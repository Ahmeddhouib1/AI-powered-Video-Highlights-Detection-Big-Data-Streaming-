# dashboard_final.py
import pandas as pd
import plotly.express as px
from dash import Dash, dcc, html
from dash.dependencies import Input, Output
import subprocess
import io

# === Fonctions robustes de lecture HDFS ===
def read_hdfs_csv(hdfs_path):
    """Lire un CSV depuis HDFS et retourner un DataFrame Pandas"""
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

def read_hdfs_parquet(hdfs_path):
    """Lire tous les fichiers Parquet depuis HDFS et retourner un DataFrame Pandas"""
    try:
        # lister les fichiers Parquet
        ls_output = subprocess.check_output(
            f"docker exec hadoop-master hdfs dfs -ls {hdfs_path}", 
            shell=True, text=True
        )
        parquet_files = [line.split()[-1] for line in ls_output.splitlines() if line.endswith(".parquet")]
        if not parquet_files:
            print(f"⚠️ Aucun fichier Parquet trouvé dans {hdfs_path}")
            return pd.DataFrame()

        dfs = []
        for file in parquet_files:
            tmp_file = "/tmp/temp.parquet"
            subprocess.run(f"docker exec hadoop-master hdfs dfs -getmerge {file} {tmp_file}", shell=True)
            dfs.append(pd.read_parquet(tmp_file))
        return pd.concat(dfs, ignore_index=True)
    except Exception as e:
        print(f"❌ Erreur Parquet HDFS ({hdfs_path}): {e}")
        return pd.DataFrame()

# === Créer l'application Dash ===
app = Dash(__name__)
app.title = "🎥 Tableau de bord - Analyse Vidéo Streaming"

app.layout = html.Div([
    html.H1("📊 Tableau de bord d'analyse vidéo", style={'textAlign': 'center'}),

    html.H2("📈 Actions les plus fréquentes"),
    dcc.Graph(id="actions-graph"),

    html.H2("🔥 Vidéos les plus populaires"),
    dcc.Graph(id="videos-graph"),

    html.H2("⚡ Moments forts (temps réel)"),
    dcc.Dropdown(id="video-dropdown", placeholder="Sélectionner une vidéo"),
    dcc.Graph(id="highlights-graph"),
    html.Pre(id="highlights-table"),

    dcc.Interval(id='interval-component', interval=10*1000, n_intervals=0)
])

# === Callback principal ===
@app.callback(
    Output("actions-graph", "figure"),
    Output("videos-graph", "figure"),
    Output("video-dropdown", "options"),
    Output("highlights-graph", "figure"),
    Output("highlights-table", "children"),
    Input("video-dropdown", "value"),
    Input("interval-component", "n_intervals")
)
def update_dashboard(selected_video, n_intervals):
    # Lire les données CSV
    actions_df = read_hdfs_csv("/results/actions_stats")
    videos_df = read_hdfs_csv("/results/video_stats")
    
    # Lire les highlights Parquet
    highlights_df = read_hdfs_parquet("/results/highlights_streaming")

    # Graph actions
    actions_fig = px.bar(
        actions_df,
        x="event_type" if 'event_type' in actions_df.columns else actions_df.columns[0],
        y="nombre" if 'nombre' in actions_df.columns else actions_df.columns[1],
        color="event_type" if 'event_type' in actions_df.columns else actions_df.columns[0],
        title="Nombre d'interactions par type d'action"
    ) if not actions_df.empty else px.bar(title="Aucun résultat disponible")

    # Graph vidéos
    videos_fig = px.bar(
        videos_df.head(10),
        x="video_id" if 'video_id' in videos_df.columns else videos_df.columns[0],
        y="interactions" if 'interactions' in videos_df.columns else videos_df.columns[1],
        color="video_id" if 'video_id' in videos_df.columns else videos_df.columns[0],
        title="Top 10 des vidéos les plus interactives"
    ) if not videos_df.empty else px.bar(title="Aucun résultat disponible")

    # Dropdown vidéos
    dropdown_options = [{"label": vid, "value": vid} for vid in highlights_df["video_id"].unique()] if not highlights_df.empty else []

    # Graph moments forts
    if selected_video and not highlights_df.empty:
        df_video = highlights_df[highlights_df["video_id"] == selected_video]
        x_axis = "window.start" if "window.start" in df_video.columns else df_video.columns[0]
        highlights_fig = px.bar(
            df_video,
            x=x_axis,
            y="interest_score" if "interest_score" in df_video.columns else df_video.columns[1],
            color="video_id" if "video_id" in df_video.columns else df_video.columns[0],
            title=f"Moments forts (temps réel) - Vidéo {selected_video}"
        )
        table_text = df_video.to_markdown(index=False) if not df_video.empty else "Aucun moment fort disponible."
    else:
        highlights_fig = px.bar(title="Aucun moment fort disponible")
        table_text = "Aucun moment fort disponible."

    return actions_fig, videos_fig, dropdown_options, highlights_fig, table_text

# === Lancer le serveur ===
if __name__ == "__main__":
    app.run(port=8050)
