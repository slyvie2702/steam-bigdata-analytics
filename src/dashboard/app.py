"""T8–T9 — Dashboard Streamlit: Hệ thống phân tích hành vi người chơi & gợi ý game Steam.

Chạy:  streamlit run src/dashboard/app.py
Dữ liệu: SQLite serving layer (data/serving/steam_serving.db) do export_serving.py tạo ra.
Có thể đổi DB bằng biến môi trường STEAM_DB. Nếu chưa có DB đầy đủ, app tự dùng DB của bộ mẫu.
"""
import gzip
import json
import math
import os
import sqlite3
import urllib.request

try:
    import fcntl
except ImportError:
    fcntl = None

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
NAVY, BLUE, LIGHT, ORANGE, RED, GREEN = "#044F9E", "#2072B7", "#E8F1FB", "#F39C12", "#D64541", "#27AE60"
PALETTE = [NAVY, BLUE, "#5DADE2", ORANGE, GREEN, RED, "#8E44AD"]

st.set_page_config(page_title="Steam Big Data – HUIT", page_icon="🎮", layout="wide")
st.markdown(f"""
<style>
.block-container {{padding-top: 1.2rem;}}
.huit-header {{background: linear-gradient(90deg, {NAVY}, {BLUE}); color: white; padding: 18px 24px;
              border-radius: 10px; margin-bottom: 14px;}}
.huit-header h2 {{color: white; margin: 0; font-size: 1.55rem;}}
.huit-header p {{margin: 4px 0 0 0; opacity: .9;}}
div[data-testid="stMetric"] {{background: {LIGHT}; border-left: 5px solid {NAVY}; padding: 10px 14px; border-radius: 8px;}}
.persona {{background: {LIGHT}; border-left: 6px solid {BLUE}; padding: 12px 16px; border-radius: 8px;}}
.small-note {{color: #555; font-size: .88rem;}}
</style>""", unsafe_allow_html=True)


# ----------------------------------------------------------------------------- dữ liệu
DEFAULT_SERVING_DB_URL = (
    "https://github.com/slyvie2702/steam-bigdata-analytics/releases/download/"
    "v1.0-serving-data/steam_serving.db.gz"
)
MIN_VALID_DB_BYTES = 1_000_000
CHUNK_SIZE = 1024 * 1024  # 1 MB


def _download_and_extract_db(db_path: str, url: str) -> str:
    parent = os.path.dirname(os.path.abspath(db_path))
    os.makedirs(parent, exist_ok=True)
    lock_path = db_path + ".lock"
    gz_tmp = f"{db_path}.{os.getpid()}.gz.tmp"
    db_tmp = f"{db_path}.{os.getpid()}.db.tmp"

    with open(lock_path, "wb") as lock_fh:
        if fcntl is not None:
            fcntl.flock(lock_fh.fileno(), fcntl.LOCK_EX)
        try:
            # Re-check inside lock in case another worker already finished downloading
            if os.path.exists(db_path) and os.path.getsize(db_path) > MIN_VALID_DB_BYTES:
                return db_path

            req = urllib.request.Request(url, headers={"User-Agent": "steam-bigdata-dashboard/1.0"})
            with urllib.request.urlopen(req, timeout=300) as resp, open(gz_tmp, "wb") as out_gz:
                while True:
                    chunk = resp.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    out_gz.write(chunk)

            with gzip.open(gz_tmp, "rb") as in_gz, open(db_tmp, "wb") as out_db:
                while True:
                    chunk = in_gz.read(CHUNK_SIZE)
                    if not chunk:
                        break
                    out_db.write(chunk)

            if os.path.getsize(db_tmp) <= MIN_VALID_DB_BYTES:
                raise RuntimeError("Downloaded serving DB is unexpectedly small.")

            os.replace(db_tmp, db_path)
            return db_path
        finally:
            for tmp in (gz_tmp, db_tmp):
                if os.path.exists(tmp):
                    try:
                        os.remove(tmp)
                    except OSError:
                        pass
            if fcntl is not None:
                fcntl.flock(lock_fh.fileno(), fcntl.LOCK_UN)


def ensure_serving_db(db_path: str) -> str:
    if os.path.exists(db_path) and os.path.getsize(db_path) > MIN_VALID_DB_BYTES:
        return db_path
    url = os.environ.get("SERVING_DB_URL", DEFAULT_SERVING_DB_URL)
    with st.spinner("Đang tải & giải nén cơ sở dữ liệu Steam (~60 MB) cho lần khởi động đầu tiên..."):
        return _download_and_extract_db(db_path, url)


def find_db():
    env_db = os.environ.get("SERVING_DB_PATH") or os.environ.get("STEAM_DB")
    if env_db:
        return ensure_serving_db(env_db)

    default_db = os.path.join(ROOT, "data/serving/steam_serving.db")
    if os.path.exists(default_db) and os.path.getsize(default_db) > MIN_VALID_DB_BYTES:
        return default_db

    try:
        return ensure_serving_db(default_db)
    except Exception as exc:
        sample_db = os.path.join(ROOT, "data/sample_run/serving/steam_serving.db")
        if os.path.exists(sample_db):
            st.warning(f"Không tải được DB đầy đủ ({exc}); đang dùng bộ dữ liệu mẫu cục bộ.")
            return sample_db
        st.error(f"Không thể tải serving DB từ GitHub Release: {exc}")
        return None


DB = find_db()


@st.cache_resource
def get_con(path):
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True, check_same_thread=False)


@st.cache_data(show_spinner=False)
def q(sql, params=()):
    return pd.read_sql_query(sql, get_con(DB), params=params)


def has_table(name):
    return not q("SELECT name FROM sqlite_master WHERE type='table' AND name=?", (name,)).empty


def fmt_int(x):
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "—"
    return f"{int(x):,}".replace(",", ".")


def fmt_tags(s, n=4):
    if s is None or (isinstance(s, float) and math.isnan(s)) or s == "":
        return "—"
    return ", ".join(str(s).split("|")[:n])


def fmt_price(x):
    if x is None or (isinstance(x, float) and math.isnan(x)):
        return "—"
    return "Miễn phí" if x == 0 else "$" + f"{x:,.2f}"


def is_true(v):
    return v in (1, True, "True", "true", "1")


def style_fig(fig, h=380):
    fig.update_layout(height=h, margin=dict(l=10, r=10, t=50, b=10), font=dict(family="Arial", size=12),
                      title_font=dict(color=NAVY, size=15), plot_bgcolor="white", legend=dict(orientation="h", y=-0.2))
    fig.update_xaxes(showgrid=False)
    fig.update_yaxes(gridcolor="#eee")
    return fig


st.markdown("""<div class="huit-header"><h2>🎮 Phân tích hành vi người chơi & Gợi ý game trên Steam</h2>
<p>Hadoop HDFS · Apache Spark (PySpark, Spark SQL, MLlib ALS & K-Means) · Đồ án môn Dữ liệu lớn – HUIT</p></div>""",
            unsafe_allow_html=True)

if DB is None:
    st.error("Chưa tìm thấy serving DB. Hãy chạy pipeline: run_pipeline.sh (hoặc run_pipeline.sh --sample).")
    st.stop()

meta = dict(q("SELECT key, value FROM meta").values) if has_table("meta") else {}
with st.sidebar:
    st.markdown(f"### 📦 Serving layer\n`{os.path.relpath(DB, ROOT) if os.path.abspath(DB).startswith(os.path.abspath(ROOT)) else os.path.basename(DB)}`")
    if meta.get("sample_mode") == "True":
        st.warning("Đang dùng **bộ dữ liệu mẫu** (10k dòng). Chạy pipeline đầy đủ để có số liệu thật.")
    else:
        st.success("Đang dùng kết quả chạy trên **toàn bộ dữ liệu Kaggle thật**.")
    st.caption(f"Cập nhật: {meta.get('built_at', '—')} (giờ máy chạy pipeline)")
    st.markdown("---\n**Nhóm thực hiện**\n- Nguyễn Huy Thanh – 2001230885 (NT)\n- Nguyễn Hữu Đạt – 2001230159\n"
                "- Nguyễn Lê Đăng Khoa – 2001230399\n- Phạm Nhật Minh – 2001230513\n- Huỳnh Ngọc Phước – 2001230698")

tab1, tab2, tab3, tab4 = st.tabs(["📊 Tổng quan thị trường Steam", "👥 Phân cụm hành vi game thủ",
                                  "🎯 Demo gợi ý game (ALS & Cold-start)", "⚡ So sánh Spark/Parquet vs MongoDB"])

# ============================================================================ TAB 1 — EDA
with tab1:
    k = q("SELECT * FROM ms_kpi_summary").iloc[0]
    c = st.columns(5)
    c[0].metric("Tổng số game", fmt_int(k.total_games), f"{fmt_int(k.games_with_reviews)} game có review", delta_color="off")
    c[1].metric("Người dùng (sau làm sạch)", fmt_int(k.total_users))
    c[2].metric("Lượt đánh giá (sau làm sạch)", fmt_int(k.total_reviews))
    c[3].metric("Tỷ lệ khuyến nghị", f"{k.recommended_ratio * 100:.2f}%")
    c[4].metric("Tổng giờ chơi ghi nhận", fmt_int(k.total_hours) + " h", f"TB {k.avg_hours_per_review:.1f} h/review",
                delta_color="off")

    a, b = st.columns(2)
    gy = q("SELECT * FROM ms_games_by_year WHERE release_year BETWEEN 1997 AND 2023 ORDER BY release_year")
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_bar(x=gy.release_year, y=gy.n_games, name="Số game phát hành", marker_color=BLUE)
    fig.add_scatter(x=gy.release_year, y=gy.avg_positive_ratio, name="% đánh giá tích cực TB", mode="lines+markers",
                    line=dict(color=ORANGE), secondary_y=True)
    fig.update_layout(title="Số game phát hành theo năm & mức độ hài lòng")
    fig.update_yaxes(title_text="Số game", secondary_y=False)
    fig.update_yaxes(title_text="% tích cực", secondary_y=True, range=[0, 100])
    a.plotly_chart(style_fig(fig), use_container_width=True)

    ry = q("SELECT * FROM ms_reviews_by_year ORDER BY year")
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_bar(x=ry.year, y=ry.n_reviews, name="Số lượt đánh giá", marker_color=NAVY)
    fig.add_scatter(x=ry.year, y=ry.recommended_ratio * 100, name="% khuyến nghị", mode="lines+markers",
                    line=dict(color=GREEN), secondary_y=True)
    fig.update_layout(title="Lượt đánh giá theo năm viết review")
    fig.update_yaxes(title_text="% khuyến nghị", secondary_y=True, range=[0, 100])
    b.plotly_chart(style_fig(fig), use_container_width=True)

    a, b = st.columns(2)
    metric = a.radio("Xếp hạng thể loại (tags) theo", ["Số game", "Số lượt đánh giá"], horizontal=True)
    if metric == "Số game":
        tt = q("SELECT tag, n_games AS v, avg_positive_ratio FROM ms_top_tags ORDER BY n_games DESC LIMIT 20")
    else:
        tt = q("SELECT tag, n_reviews AS v, recommended_ratio * 100 AS avg_positive_ratio FROM ms_top_tags_by_reviews "
               "ORDER BY n_reviews DESC LIMIT 20")
    fig = px.bar(tt.iloc[::-1], x="v", y="tag", orientation="h", color="avg_positive_ratio",
                 color_continuous_scale=["#BBD4EE", NAVY], labels={"v": metric, "tag": "", "avg_positive_ratio": "% tích cực"},
                 title=f"Top 20 thể loại theo {metric.lower()}")
    a.plotly_chart(style_fig(fig, 520), use_container_width=True)

    hq = q("SELECT * FROM ms_hours_quantiles").iloc[0]
    qh = json.loads(hq.q_hours) if isinstance(hq.q_hours, str) else []
    hr = q("SELECT CAST(bin_start AS REAL) AS bin_start, n FROM ms_hours_hist_raw ORDER BY 1")
    hl = q("SELECT CAST(bin_start AS REAL) AS bin_start, n FROM ms_hours_hist_log1p ORDER BY 1")
    fig = make_subplots(rows=2, cols=1, subplot_titles=(f"Giờ chơi gốc (độ lệch skewness = {hq.skew_hours:.2f})",
                                                        f"Sau log1p(hours) (skewness = {hq.skew_log1p_hours:.2f})"),
                        vertical_spacing=0.18)
    fig.add_bar(x=hr.bin_start + 10, y=hr.n, marker_color=RED, name="hours", row=1, col=1)
    fig.add_bar(x=hl.bin_start + 0.125, y=hl.n, marker_color=GREEN, name="log1p(hours)", row=2, col=1)
    fig.update_layout(title="Phân bố giờ chơi: vì sao dùng log1p cho implicit_score", showlegend=False)
    b.plotly_chart(style_fig(fig, 520), use_container_width=True)
    if len(qh) >= 7:
        b.markdown(f"<span class='small-note'>Trung vị {qh[2]:.1f} h, trung bình {hq['mean']:.1f} h, P99 = {qh[6]:.0f} h; "
                   f"dữ liệu bị chặn trên ở 1000 h ({fmt_int(hq.n_near_cap)} review ≥ 999 h). log1p nén biên độ để các tài "
                   "khoản cày hàng nghìn giờ không lấn át mô hình ALS.</span>", unsafe_allow_html=True)

    a, b, c3 = st.columns([1.3, 1, 1])
    pdist = q("SELECT * FROM ms_price_distribution ORDER BY bin_order")
    fig = make_subplots(specs=[[{"secondary_y": True}]])
    fig.add_bar(x=pdist.price_bin, y=pdist.n_games, name="Số game", marker_color=BLUE)
    fig.add_scatter(x=pdist.price_bin, y=pdist.recommended_ratio * 100, name="% khuyến nghị (review)",
                    mode="lines+markers", line=dict(color=ORANGE), secondary_y=True)
    fig.add_scatter(x=pdist.price_bin, y=pdist.avg_positive_ratio, name="% tích cực TB (Steam)",
                    mode="lines+markers", line=dict(color=GREEN, dash="dot"), secondary_y=True)
    fig.update_yaxes(range=[50, 100], secondary_y=True)
    fig.update_layout(title="Phân bố giá & mức độ hài lòng")
    a.plotly_chart(style_fig(fig, 400), use_container_width=True)
    rr = q("SELECT * FROM ms_recommendation_ratio")
    rr["label"] = rr.is_recommended.map(lambda v: "Khuyến nghị" if is_true(v) else "Không khuyến nghị")
    fig = px.pie(rr, names="label", values="n", hole=.5, color="label",
                 color_discrete_map={"Khuyến nghị": NAVY, "Không khuyến nghị": RED}, title="Tỷ lệ khuyến nghị")
    b.plotly_chart(style_fig(fig, 400), use_container_width=True)
    ua = q("SELECT * FROM ms_user_activity_dist ORDER BY bin_order")
    fig = px.bar(ua, x="reviews_bin", y="n_users", title="Số review mỗi người dùng (độ thưa dữ liệu)",
                 labels={"reviews_bin": "Số review", "n_users": "Số người dùng"}, color_discrete_sequence=[NAVY])
    c3.plotly_chart(style_fig(fig, 400), use_container_width=True)

    a, b = st.columns(2)
    a.markdown("**🏆 Game được đánh giá nhiều nhất (dữ liệu đã làm sạch)**")
    mr = q("SELECT title AS 'Tên game', release_year AS 'Năm', n_reviews_clean AS 'Số review', "
           "ROUND(rec_ratio_clean*100,1) AS '% khuyến nghị', avg_hours AS 'Giờ chơi TB' FROM ms_most_reviewed_games")
    a.dataframe(mr, hide_index=True, use_container_width=True, height=380)
    b.markdown("**⭐ Game có tỷ lệ tích cực cao nhất (≥ 5.000 đánh giá trên Steam)**")
    tr = q("SELECT title AS 'Tên game', release_year AS 'Năm', positive_ratio AS '% tích cực', "
           "user_reviews AS 'Đánh giá Steam', rating AS 'Xếp loại' FROM ms_top_rated_games")
    b.dataframe(tr, hide_index=True, use_container_width=True, height=380)

# ============================================================================ TAB 2 — K-MEANS
with tab2:
    if not has_table("cluster_profile"):
        st.info("Chưa có kết quả K-Means trong serving DB.")
    else:
        sw = q("SELECT * FROM kmeans_sweep ORDER BY k")
        prof = q("SELECT * FROM cluster_profile ORDER BY n_users DESC").reset_index(drop=True)
        chosen = int(meta.get("chosen_k") or len(prof))
        c = st.columns(4)
        c[0].metric("Số cụm được chọn (k)", chosen)
        c[1].metric("Silhouette (k được chọn)", f"{sw.loc[sw.k == chosen, 'silhouette'].iloc[0]:.4f}")
        c[2].metric("Số người dùng được phân cụm", fmt_int(prof.n_users.sum()))
        c[3].metric("Cụm lớn nhất", prof.iloc[0].cluster_name_vi, f"{prof.iloc[0].share * 100:.1f}% người dùng", delta_color="off")

        a, b = st.columns(2)
        fig = make_subplots(specs=[[{"secondary_y": True}]])
        fig.add_scatter(x=sw.k, y=sw.silhouette, name="Silhouette", mode="lines+markers", line=dict(color=NAVY, width=3))
        fig.add_scatter(x=sw.k, y=sw.wssse, name="WSSSE (Elbow)", mode="lines+markers", line=dict(color=ORANGE, dash="dash"),
                        secondary_y=True)
        fig.add_vline(x=chosen, line_dash="dot", line_color=RED, annotation_text=f"k = {chosen}")
        fig.update_layout(title="Chọn số cụm k: Silhouette Score & Elbow (WSSSE)")
        fig.update_yaxes(title_text="Silhouette", secondary_y=False)
        fig.update_yaxes(title_text="WSSSE", secondary_y=True)
        a.plotly_chart(style_fig(fig), use_container_width=True)
        fig = px.pie(prof, names="cluster_name_vi", values="n_users", hole=.45, color_discrete_sequence=PALETTE,
                     title="Phân bố người chơi theo cụm")
        b.plotly_chart(style_fig(fig), use_container_width=True)

        a, b = st.columns([1.1, 1])
        dims = ["z_log_total_hours", "z_log_num_games", "z_log_num_reviews", "z_positive_ratio"]
        labels = ["Tổng giờ chơi", "Số game sở hữu", "Số review", "Tỷ lệ khuyến nghị"]
        fig = go.Figure()
        for i, r in prof.iterrows():
            vals = [float(r[d]) for d in dims]
            fig.add_trace(go.Scatterpolar(r=vals + vals[:1], theta=labels + labels[:1], fill="toself", opacity=.55,
                                          name=r.cluster_name_vi, line=dict(color=PALETTE[i % len(PALETTE)])))
        fig.update_layout(title="Chân dung cụm (tâm cụm, z-score sau chuẩn hóa)", polar=dict(radialaxis=dict(visible=True)))
        a.plotly_chart(style_fig(fig, 430), use_container_width=True)
        long = prof.melt(id_vars=["cluster_name_vi"], value_vars=["median_total_hours", "median_num_games", "median_num_reviews"],
                         var_name="feat", value_name="v")
        long["feat"] = long.feat.map({"median_total_hours": "Trung vị tổng giờ chơi", "median_num_games": "Trung vị số game sở hữu",
                                      "median_num_reviews": "Trung vị số review"})
        fig = px.bar(long, x="feat", y="v", color="cluster_name_vi", barmode="group", log_y=True,
                     color_discrete_sequence=PALETTE, labels={"v": "Giá trị (thang log)", "feat": "", "cluster_name_vi": "Cụm"},
                     title="So sánh đặc trưng gốc giữa các cụm (trung vị)")
        b.plotly_chart(style_fig(fig, 430), use_container_width=True)

        show = prof[["cluster_id", "cluster_name", "cluster_name_vi", "n_users", "share", "mean_total_hours", "median_total_hours",
                     "mean_num_games", "median_num_games", "mean_num_reviews", "median_num_reviews", "mean_positive_ratio"]].copy()
        show["share"] = (show.share * 100).round(2)
        show.columns = ["ID", "Persona", "Tên cụm", "Số user", "% user", "TB giờ chơi", "Trung vị giờ chơi", "TB số game",
                        "Trung vị số game", "TB số review", "Trung vị số review", "TB tỷ lệ khuyến nghị"]
        st.markdown("**📋 Bảng đặc trưng từng cụm (đơn vị gốc)**")
        st.dataframe(show.round(2), hide_index=True, use_container_width=True)

        sel = st.selectbox("Xem thể loại & game ưa chuộng của cụm", prof.cluster_name_vi.tolist())
        cid = int(prof.loc[prof.cluster_name_vi == sel, "cluster_id"].iloc[0])
        a, b = st.columns(2)
        ctt = q("SELECT tag, share FROM cluster_top_tags WHERE cluster_id=? ORDER BY rank", (cid,))
        fig = px.bar(ctt.iloc[::-1], x="share", y="tag", orientation="h", color_discrete_sequence=[BLUE],
                     labels={"share": "Tỷ trọng tag trong các review của cụm", "tag": ""}, title=f"Top tags – {sel}")
        fig.update_xaxes(tickformat=".1%")
        a.plotly_chart(style_fig(fig, 400), use_container_width=True)
        ctg = q("SELECT c.rank AS 'Hạng', g.title AS 'Tên game', c.n_reviews AS 'Số review trong cụm', "
                "ROUND(c.rec_ratio*100,1) AS '% khuyến nghị', g.tags FROM cluster_top_games c "
                "LEFT JOIN games g USING(app_id) WHERE cluster_id=? ORDER BY c.rank", (cid,))
        ctg["Thể loại"] = ctg.pop("tags").map(lambda s: fmt_tags(s, 3))
        b.markdown(f"**🎮 Game được cụm “{sel}” đánh giá nhiều nhất**")
        b.dataframe(ctg, hide_index=True, use_container_width=True, height=380)


# ============================================================================ TAB 3 — GỢI Ý
def cold_start(tags, seed_app=None, exclude=(), max_price=None, min_pos=0, k=10):
    """Fallback theo tags + độ phổ biến (người chơi mới hoặc user chưa có trong serving set)."""
    weights = {t: 1.0 for t in tags}
    if seed_app is not None:
        seed_tags = q("SELECT tag, tag_pos FROM game_tags WHERE app_id=? AND tag_pos < 6 ORDER BY tag_pos", (int(seed_app),))
        for _, r in seed_tags.iterrows():
            weights[r.tag] = weights.get(r.tag, 0) + 1.0 / (1 + r.tag_pos * 0.3)
    if not weights:
        return pd.DataFrame()
    ph = ",".join("?" * len(weights))
    cand = q(f"SELECT gt.app_id, gt.tag, gt.tag_pos FROM game_tags gt JOIN games g USING(app_id) "
             f"WHERE gt.tag IN ({ph}) AND gt.tag_pos < 10 AND g.n_reviews_clean >= 20", tuple(weights))
    if cand.empty:
        return pd.DataFrame()
    cand = cand.copy()
    cand["w"] = [weights[t] / (1 + p * 0.15) for t, p in zip(cand.tag, cand.tag_pos)]
    agg = cand.groupby("app_id").agg(match=("w", "sum"), matched=("tag", lambda s: ", ".join(sorted(set(s))))).reset_index()
    g = q("SELECT app_id, title, price_final, positive_ratio, tags, pop_score, n_reviews_clean, release_year FROM games")
    df = agg.merge(g, on="app_id")
    excl = set(int(x) for x in exclude) | ({int(seed_app)} if seed_app is not None else set())
    df = df[~df.app_id.isin(excl)]
    if max_price is not None:
        df = df[df.price_final.fillna(0) <= max_price]
    df = df[df.positive_ratio.fillna(0) >= min_pos]
    if df.empty:
        return df
    df = df.copy()
    df["score"] = 0.6 * df.match / df.match.max() + 0.4 * df.pop_score / max(df.pop_score.max(), 1e-9)
    df = df.sort_values(["score", "n_reviews_clean"], ascending=False).head(k).reset_index(drop=True)
    df["rank"] = range(1, len(df) + 1)
    return df


def rec_table(df, score_col, extra=None):
    out = pd.DataFrame({
        "Hạng": df["rank"].values, "Tên game": df.title.fillna("—").values,
        "Năm": df.release_year.astype("Int64").values, "Giá": df.price_final.map(fmt_price).values,
        "% tích cực": df.positive_ratio.map(lambda v: "—" if pd.isna(v) else f"{v:.0f}%").values,
        "Thể loại (tags)": df.tags.map(fmt_tags).values, "Điểm": df[score_col].astype(float).round(4).values})
    for k_, v in (extra or {}).items():
        out[k_] = df[v].values
    return out


with tab3:
    mode = st.radio("Chế độ demo", ["A. Người chơi đã có lịch sử (User ID → ALS)",
                                    "B. Người chơi mới (Cold-start theo thể loại / game mẫu)"], horizontal=True)
    all_tags = q("SELECT tag, COUNT(*) n FROM fallback_by_tag GROUP BY tag ORDER BY n DESC, tag").tag.tolist()
    top_tags = q("SELECT tag FROM ms_top_tags_by_reviews ORDER BY n_reviews DESC").tag.tolist()
    tag_options = top_tags + [t for t in all_tags if t not in top_tags]
    if mode.startswith("A"):
        su = q("SELECT user_id, n_reviews, cluster_name, main_source FROM serving_users "
               "ORDER BY CASE WHEN n_reviews BETWEEN 8 AND 60 THEN 0 ELSE 1 END, (user_id * 7919) % 100003 LIMIT 300")
        su_map = {int(r.user_id): f"{int(r.user_id)} · {int(r.n_reviews)} review · {r.cluster_name or '—'}"
                  for r in su.itertuples()}
        c1, c2 = st.columns([1, 1])
        pick = c1.selectbox("Chọn nhanh một User ID có sẵn (300 user mẫu)", list(su_map), format_func=lambda u: su_map[u])
        typed = c2.text_input("…hoặc nhập User ID bất kỳ", placeholder="vd: " + str(list(su_map)[0] if su_map else ""))
        uid = None
        if typed.strip():
            if typed.strip().isdigit():
                uid = int(typed.strip())
            else:
                st.error("User ID phải là số nguyên.")
        elif pick is not None:
            uid = int(pick)
        if uid is not None:
            recs = q("SELECT t.rank, t.app_id, t.predicted_score, t.source, g.title, g.price_final, g.positive_ratio, g.tags, "
                     "g.release_year FROM top_n t LEFT JOIN games g USING(app_id) WHERE t.user_id=? ORDER BY t.rank", (uid,))
            if recs.empty:
                st.warning(f"User {uid} không nằm trong tập người dùng đã sinh gợi ý sẵn (serving set). Hệ thống chuyển sang "
                           "**cơ chế Cold-start**: chọn thể loại yêu thích bên dưới (hoặc chế độ B) để nhận gợi ý.")
                ft = st.multiselect("Thể loại yêu thích", tag_options, default=tag_options[:2], max_selections=3, key="cold_a")
                res = cold_start(ft) if ft else pd.DataFrame()
                if not res.empty:
                    st.dataframe(rec_table(res, "score", {"Khớp thể loại": "matched"}), hide_index=True, use_container_width=True)
            else:
                cl = q("SELECT * FROM user_clusters WHERE user_id=?", (uid,))
                hist = q("SELECT h.app_id, g.title, h.hours, h.is_recommended, h.date, g.tags FROM user_history h "
                         "LEFT JOIN games g USING(app_id) WHERE h.user_id=? ORDER BY h.hours DESC", (uid,))
                nrev = q("SELECT n_reviews FROM serving_users WHERE user_id=?", (uid,))
                a, b = st.columns([1, 2])
                with a:
                    if not cl.empty:
                        r = cl.iloc[0]
                        st.markdown(f"""<div class="persona"><b>👤 User {uid}</b><br>
                        Cụm K-Means: <b>{r.cluster_name_vi}</b> ({r.cluster_name})<br>
                        Tổng giờ chơi (từ review): <b>{r.total_hours:,.1f} h</b><br>
                        Số game sở hữu: <b>{fmt_int(r.num_games)}</b> · Số review: <b>{fmt_int(r.num_reviews)}</b><br>
                        Tỷ lệ khuyến nghị: <b>{r.positive_ratio * 100:.1f}%</b></div>""", unsafe_allow_html=True)
                    tag_cnt = {}
                    for s in hist.tags.dropna():
                        for t in s.split("|")[:5]:
                            tag_cnt[t] = tag_cnt.get(t, 0) + 1
                    if tag_cnt:
                        tc = pd.DataFrame(sorted(tag_cnt.items(), key=lambda kv: -kv[1])[:8], columns=["tag", "n"])
                        fig = px.bar(tc.iloc[::-1], x="n", y="tag", orientation="h", color_discrete_sequence=[BLUE],
                                     title="Thể loại trong lịch sử chơi", labels={"n": "Số game", "tag": ""})
                        st.plotly_chart(style_fig(fig, 300), use_container_width=True)
                with b:
                    st.markdown(f"**📜 Lịch sử chơi** (top {len(hist)} game theo giờ chơi / tổng "
                                f"{fmt_int(nrev.n_reviews.iloc[0]) if not nrev.empty else '—'} review)")
                    hv = pd.DataFrame({"Tên game": hist.title.fillna("—"), "Giờ chơi": hist.hours,
                                       "Khuyến nghị": hist.is_recommended.map(lambda v: "👍" if is_true(v) else "👎"),
                                       "Ngày review": hist.date, "Thể loại": hist.tags.map(lambda s: fmt_tags(s, 3))})
                    st.dataframe(hv, hide_index=True, use_container_width=True, height=300)

                st.markdown("### 🎯 Top-10 game gợi ý")
                filt = st.multiselect("Lọc gợi ý theo thể loại (tags)", tag_options, key="filt_a")
                shown = recs.copy()
                if filt:
                    shown = shown[shown.tags.fillna("").map(lambda s: any(t in s.split("|") for t in filt))]
                    if len(shown) < 10:
                        played = set(hist.app_id) | set(recs.app_id)
                        extra = cold_start(filt, exclude=played, k=10 - len(shown))
                        if not extra.empty:
                            extra = extra.rename(columns={"score": "predicted_score"})
                            extra["source"] = "Fallback_Tags (bổ sung theo bộ lọc)"
                            shown = pd.concat([shown, extra[[c_ for c_ in shown.columns if c_ in extra.columns]]],
                                              ignore_index=True)
                    shown = shown.reset_index(drop=True)
                    shown["rank"] = range(1, len(shown) + 1)
                if shown.empty:
                    st.info("Không có game phù hợp bộ lọc.")
                else:
                    st.dataframe(rec_table(shown, "predicted_score", {"Nguồn": "source"}), hide_index=True,
                                 use_container_width=True)
                    st.caption("Điểm ALS = mức độ ưa thích dự đoán (implicitPrefs, càng cao càng phù hợp). Game người dùng đã "
                               "review được loại khỏi danh sách. Nguồn Fallback_Tags = gợi ý theo thể loại & độ phổ biến.")
    else:
        c1, c2 = st.columns([2, 2])
        tags = c1.multiselect("Chọn 1–3 thể loại yêu thích", tag_options, default=tag_options[:1], max_selections=3)
        pop_games = q("SELECT app_id, title FROM games WHERE n_reviews_clean > 0 ORDER BY n_reviews_clean DESC LIMIT 2000")
        gmap = {int(r.app_id): r.title for r in pop_games.itertuples()}
        seed = c2.selectbox("…và/hoặc 1 tựa game mẫu bạn thích (tùy chọn)", [None] + list(gmap),
                            format_func=lambda a: "— Không chọn —" if a is None else gmap[a])
        c3, c4 = st.columns(2)
        maxp = c3.slider("Giá tối đa (USD, 100 = không giới hạn)", 0, 100, 100)
        minpos = c4.slider("Tỷ lệ đánh giá tích cực tối thiểu (%)", 0, 100, 70)
        if not tags and seed is None:
            st.info("Hãy chọn ít nhất 1 thể loại hoặc 1 game mẫu.")
        else:
            res = cold_start(tags, seed, max_price=None if maxp >= 100 else maxp, min_pos=minpos)
            if res.empty:
                st.warning("Không tìm thấy game phù hợp — hãy nới bộ lọc giá / tỷ lệ tích cực.")
            else:
                st.markdown("### 🆕 Top-10 gợi ý cho người chơi mới")
                st.dataframe(rec_table(res, "score", {"Khớp thể loại": "matched", "Số review": "n_reviews_clean"}),
                             hide_index=True, use_container_width=True)
                st.caption("Điểm = 0,6 × mức khớp thể loại (ưu tiên tag đứng đầu của game) + 0,4 × độ phổ biến "
                           "(Bayesian tỷ lệ khuyến nghị × log(1 + số review)). Chỉ xét game có ≥ 20 review.")

# ============================================================================ TAB 4 — BENCHMARK
with tab4:
    bpath = os.path.join(ROOT, "docs/metrics_benchmark_nosql.json")
    if not os.path.exists(bpath):
        st.info("Chưa có kết quả benchmark. Chạy: python src/benchmark/benchmark_spark_vs_mongo.py")
    else:
        with open(bpath, encoding="utf-8") as fh:
            bm = json.load(fh)
        hw = bm.get("hardware", {})
        st.markdown(f"**Phương pháp:** {bm.get('methodology', {}).get('summary', '')}")
        st.caption(f"Phần cứng: {hw.get('cpu', '')} · {hw.get('cores', '')} lõi · RAM {hw.get('ram_gb', '')} GB · "
                   f"Spark {bm.get('versions', {}).get('spark', '')} · MongoDB {bm.get('versions', {}).get('mongodb', '')}")
        for size_key, res in bm.get("results", {}).items():
            st.markdown(f"#### Bộ dữ liệu: {size_key} dòng recommendations")
            rows = [{"Truy vấn": v["label"], "Spark + Parquet (ms)": v["spark_ms"], "MongoDB (ms)": v["mongo_ms"],
                     "Nhanh hơn": v["winner"], "Chênh lệch (lần)": v["speedup"]} for v in res["queries"].values()]
            df = pd.DataFrame(rows)
            a, b = st.columns([1.2, 1])
            long = df.melt(id_vars="Truy vấn", value_vars=["Spark + Parquet (ms)", "MongoDB (ms)"], var_name="Hệ thống",
                           value_name="ms")
            fig = px.bar(long, x="Truy vấn", y="ms", color="Hệ thống", barmode="group", log_y=True, text_auto=".0f",
                         color_discrete_map={"Spark + Parquet (ms)": NAVY, "MongoDB (ms)": GREEN},
                         title="Độ trễ trung bình (ms, thang log — thấp hơn là tốt hơn)")
            a.plotly_chart(style_fig(fig, 420), use_container_width=True)
            b.dataframe(df, hide_index=True, use_container_width=True)
            ing = res.get("ingestion", {})
            if ing:
                b.markdown(f"**Nạp dữ liệu:** Spark ghi Parquet {ing.get('spark_write_parquet_s')} s · MongoDB insert "
                           f"{ing.get('mongo_insert_s')} s + tạo index {ing.get('mongo_index_s')} s")
            stg = res.get("storage_mb", {})
            if stg:
                sdf = pd.DataFrame([{"Định dạng": k_, "MB": v} for k_, v in stg.items()])
                fig = px.bar(sdf, x="Định dạng", y="MB", text_auto=".1f", color_discrete_sequence=[BLUE],
                             title="Dung lượng lưu trữ cùng một tập dữ liệu")
                b.plotly_chart(style_fig(fig, 300), use_container_width=True)
        png = os.path.join(ROOT, "docs/figures/benchmark_spark_vs_mongodb.png")
        if os.path.exists(png):
            with st.expander("🖼️ Biểu đồ dùng cho báo cáo (PNG)"):
                st.image(png, use_container_width=True)
        if bm.get("takeaways"):
            st.markdown("#### 💡 Kết luận kiến trúc")
            for t in bm["takeaways"]:
                st.markdown(f"- {t}")
