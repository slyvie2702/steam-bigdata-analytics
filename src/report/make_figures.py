"""Sinh biểu đồ tĩnh độ phân giải cao (PNG, 180 DPI) cho báo cáo Word & slide PPT Giai đoạn 2.

Đọc các file metrics JSON (do pipeline Spark tạo ra) trong --docs-dir và ghi vào <docs-dir>/figures/.
Mọi số liệu trên biểu đồ lấy trực tiếp từ kết quả chạy thật — không nhập tay.
"""
import argparse
import json
import math
import os

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402

NAVY, BLUE, ORANGE, GREEN, RED, GREY = "#044F9E", "#2072B7", "#F39C12", "#27AE60", "#D64541", "#8C8C8C"
PAL = [NAVY, ORANGE, GREEN, RED, BLUE, "#8E44AD", "#5DADE2"]
DPI = 180
plt.rcParams.update({"font.family": "DejaVu Sans", "font.size": 10, "axes.titleweight": "bold",
                     "axes.titlecolor": NAVY, "axes.spines.top": False, "axes.spines.right": False})


def load(d, name):
    p = os.path.join(d, name)
    if not os.path.exists(p):
        return None
    with open(p, encoding="utf-8") as f:
        return json.load(f)


def save(fig, out_dir, name, made):
    path = os.path.join(out_dir, name)
    fig.tight_layout()
    fig.savefig(path, dpi=DPI)
    plt.close(fig)
    made.append(name)
    print(f"[OK] {path}")


def fmt_thousands(x, _=None):
    if abs(x) >= 1e6:
        return f"{x / 1e6:.1f}M"
    if abs(x) >= 1e3:
        return f"{x / 1e3:.0f}K"
    return f"{x:.0f}"


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--docs-dir", default="docs")
    a = p.parse_args()
    out = os.path.join(a.docs_dir, "figures")
    os.makedirs(out, exist_ok=True)
    made = []
    eda = load(a.docs_dir, "metrics_eda.json")
    pre = load(a.docs_dir, "metrics_preprocess.json")
    als = load(a.docs_dir, "metrics_als.json")
    km = load(a.docs_dir, "metrics_kmeans.json")

    if eda:
        T = eda["tables"]
        gy = [r for r in T["games_by_year"] if r["release_year"] and 1997 <= r["release_year"] <= 2023]
        fig, ax = plt.subplots(figsize=(10, 4.6))
        ax.bar([r["release_year"] for r in gy], [r["n_games"] for r in gy], color=BLUE, label="Số game phát hành")
        ax.set_xlabel("Năm phát hành")
        ax.set_ylabel("Số game")
        ax2 = ax.twinx()
        ax2.plot([r["release_year"] for r in gy], [r["avg_positive_ratio"] for r in gy], color=ORANGE, marker="o",
                 label="% đánh giá tích cực TB")
        ax2.set_ylim(0, 100)
        ax2.set_ylabel("% tích cực")
        ax.set_title("Hình 1. Số game phát hành trên Steam theo năm & mức độ hài lòng trung bình")
        fig.legend(loc="upper left", bbox_to_anchor=(0.08, 0.9))
        save(fig, out, "fig01_games_by_year.png", made)

        tt = T["top_tags"][:15][::-1]
        fig, axes = plt.subplots(1, 2, figsize=(12, 5.4))
        axes[0].barh([r["tag"] for r in tt], [r["n_games"] for r in tt], color=NAVY)
        axes[0].set_title("Top 15 thể loại theo số game")
        axes[0].xaxis.set_major_formatter(plt.FuncFormatter(fmt_thousands))
        tb = T["top_tags_by_reviews"][:15][::-1]
        axes[1].barh([r["tag"] for r in tb], [r["n_reviews"] for r in tb], color=GREEN)
        axes[1].set_title("Top 15 thể loại theo số lượt đánh giá")
        axes[1].xaxis.set_major_formatter(plt.FuncFormatter(fmt_thousands))
        fig.suptitle("Hình 2. Thể loại (tags) phổ biến trên Steam", color=NAVY, fontweight="bold")
        save(fig, out, "fig02_top15_tags.png", made)

        hq = T["hours_quantiles"][0]
        hr, hl = T["hours_hist_raw"], T["hours_hist_log1p"]
        fig, axes = plt.subplots(1, 2, figsize=(12, 4.6))
        axes[0].bar([float(r["bin_start"]) + 10 for r in hr], [r["n"] for r in hr], width=19, color=RED)
        axes[0].set_title(f"Giờ chơi gốc — skewness = {hq['skew_hours']:.2f}")
        axes[0].set_xlabel("hours (giờ)")
        axes[0].set_ylabel("Số review")
        axes[0].yaxis.set_major_formatter(plt.FuncFormatter(fmt_thousands))
        axes[1].bar([float(r["bin_start"]) + 0.125 for r in hl], [r["n"] for r in hl], width=0.24, color=GREEN)
        axes[1].set_title(f"Sau log1p(hours) — skewness = {hq['skew_log1p_hours']:.2f}")
        axes[1].set_xlabel("log(1 + hours)")
        axes[1].yaxis.set_major_formatter(plt.FuncFormatter(fmt_thousands))
        q = hq["q_hours"]
        axes[0].text(0.45, 0.75, f"Trung vị = {q[2]:.1f} h\nTrung bình = {hq['mean']:.1f} h\nP99 = {q[6]:.0f} h",
                     transform=axes[0].transAxes, fontsize=10, bbox=dict(facecolor="white", edgecolor=GREY))
        fig.suptitle("Hình 3. Phân bố giờ chơi trước và sau biến đổi log1p (lý do dùng log1p cho implicit_score)",
                     color=NAVY, fontweight="bold")
        save(fig, out, "fig03_hours_raw_vs_log1p.png", made)

        pdist = sorted(T["price_distribution"], key=lambda r: r["bin_order"])
        fig, ax = plt.subplots(figsize=(10, 4.6))
        x = np.arange(len(pdist))
        ax.bar(x, [r["n_games"] for r in pdist], color=BLUE, label="Số game")
        ax.set_xticks(x)
        ax.set_xticklabels([r["price_bin"] for r in pdist])
        ax.set_ylabel("Số game")
        ax2 = ax.twinx()
        ax2.plot(x, [(r["recommended_ratio"] or 0) * 100 for r in pdist], color=ORANGE, marker="o", label="% khuyến nghị (review)")
        ax2.plot(x, [r["avg_positive_ratio"] for r in pdist], color=GREEN, marker="s", ls="--", label="% tích cực TB (Steam)")
        ax2.set_ylim(50, 100)
        ax.set_title("Hình 4. Phân bố giá game và mức độ hài lòng theo phân khúc giá")
        fig.legend(loc="upper right", bbox_to_anchor=(0.9, 0.9))
        save(fig, out, "fig04_price_distribution.png", made)

        ry = T["reviews_by_year"]
        fig, ax = plt.subplots(figsize=(10, 4.4))
        ax.bar([r["year"] for r in ry], [r["n_reviews"] for r in ry], color=NAVY, label="Số review")
        ax.yaxis.set_major_formatter(plt.FuncFormatter(fmt_thousands))
        ax2 = ax.twinx()
        ax2.plot([r["year"] for r in ry], [r["recommended_ratio"] * 100 for r in ry], color=GREEN, marker="o", label="% khuyến nghị")
        ax2.set_ylim(50, 100)
        ax.set_title("Hình 5. Số lượt đánh giá theo năm và tỷ lệ khuyến nghị")
        fig.legend(loc="upper left", bbox_to_anchor=(0.08, 0.9))
        save(fig, out, "fig05_reviews_by_year.png", made)

        ua = sorted(T["user_activity_dist"], key=lambda r: r["bin_order"])
        fig, ax = plt.subplots(figsize=(8, 4.2))
        tot = sum(r["n_users"] for r in ua)
        bars = ax.bar([r["reviews_bin"] for r in ua], [r["n_users"] for r in ua], color=BLUE)
        for b_, r in zip(bars, ua):
            ax.annotate(f"{r['n_users'] / tot * 100:.1f}%", (b_.get_x() + b_.get_width() / 2, b_.get_height()), ha="center",
                        va="bottom", fontsize=9)
        ax.yaxis.set_major_formatter(plt.FuncFormatter(fmt_thousands))
        ax.set_xlabel("Số review của một người dùng")
        ax.set_ylabel("Số người dùng")
        ax.set_title("Hình 6. Phân bố số review mỗi người dùng (độ thưa của ma trận User × Game)")
        save(fig, out, "fig06_user_activity_sparsity.png", made)

    if pre:
        st = pre["storage"]
        rb, pb = st["raw_bytes"], st["parquet_bytes"]
        labels = ["recommendations", "users / users_features", "games (+metadata) / games_enriched"]
        raw_v = [rb["recommendations.csv"], rb["users.csv"], rb["games.csv"] + rb["games_metadata.json"]]
        pq_v = [pb["recommendations_clean.parquet"], pb["users_features.parquet"], pb["games_enriched.parquet"]]
        fig, ax = plt.subplots(figsize=(10, 4.6))
        x = np.arange(3)
        b1 = ax.bar(x - 0.2, [v / 2 ** 20 for v in raw_v], 0.4, color=GREY, label="CSV/JSON thô")
        b2 = ax.bar(x + 0.2, [v / 2 ** 20 for v in pq_v], 0.4, color=NAVY, label="Parquet Snappy (đã làm sạch + cột mới)")
        for bars in (b1, b2):
            for b_ in bars:
                ax.annotate(f"{b_.get_height():,.1f} MB", (b_.get_x() + b_.get_width() / 2, b_.get_height()), ha="center",
                            va="bottom", fontsize=9)
        ax.set_xticks(x)
        ax.set_xticklabels(labels)
        ax.set_ylabel("MB")
        ax.legend()
        ax.set_title(f"Hình 7. Dung lượng CSV/JSON thô vs Parquet (recommendations nhỏ hơn {st['recommendations_compression_ratio']}×)")
        save(fig, out, "fig07_storage_raw_vs_parquet.png", made)

        ss = pre["stage_seconds"]
        fig, ax = plt.subplots(figsize=(9, 4))
        names = list(ss)
        ax.barh(names[::-1], [ss[n] for n in names][::-1], color=BLUE)
        for i, n in enumerate(names[::-1]):
            ax.annotate(f"{ss[n]:.1f}s", (ss[n], i), va="center", fontsize=9)
        ax.set_xlabel("Giây")
        ax.set_title(f"Hình 8. Thời gian từng bước tiền xử lý PySpark (tổng {pre['total_seconds']:.0f}s)")
        save(fig, out, "fig08_preprocess_runtime.png", made)

    if als:
        ex = als["experiments"]
        names = [e["model"].replace("Baseline_", "BL: ").replace("ALS_", "ALS ") for e in ex]
        mets = ["HitRate@10", "Precision@10", "Recall@10", "NDCG@10"]
        fig, axes = plt.subplots(1, 4, figsize=(16, 4.8))
        best = als["best_config"]["model"]
        for ax, mt in zip(axes, mets):
            vals = [e[mt] for e in ex]
            cols = [GREY if e["model"].startswith("Baseline") else (ORANGE if e["model"] == best else NAVY) for e in ex]
            bars = ax.bar(range(len(ex)), vals, color=cols)
            ax.set_xticks(range(len(ex)))
            ax.set_xticklabels(names, rotation=40, ha="right", fontsize=8)
            ax.set_title(mt)
            for b_, v in zip(bars, vals):
                ax.annotate(f"{v:.4f}", (b_.get_x() + b_.get_width() / 2, v), ha="center", va="bottom", fontsize=7)
        fig.suptitle(f"Hình 9. So sánh cấu hình ALS và baseline trên {ex[0]['eval_users']:,} người dùng đánh giá "
                     f"(cam = cấu hình tốt nhất)", color=NAVY, fontweight="bold")
        save(fig, out, "fig09_als_comparison.png", made)

    if km:
        sw = km["sweep"]
        fig, ax = plt.subplots(figsize=(9, 4.4))
        ks = [r["k"] for r in sw]
        ax.plot(ks, [r["silhouette"] for r in sw], marker="o", color=NAVY, lw=2.5, label="Silhouette")
        ax.set_xlabel("Số cụm k")
        ax.set_ylabel("Silhouette Score")
        for k_, s_ in zip(ks, [r["silhouette"] for r in sw]):
            ax.annotate(f"{s_:.3f}", (k_, s_), textcoords="offset points", xytext=(0, 7), ha="center", fontsize=9)
        ax2 = ax.twinx()
        ax2.plot(ks, [r["wssse"] for r in sw], marker="s", ls="--", color=ORANGE, label="WSSSE (Elbow)")
        ax2.set_ylabel("WSSSE")
        ax2.yaxis.set_major_formatter(plt.FuncFormatter(fmt_thousands))
        ax.axvline(km["chosen_k"], color=RED, ls=":", lw=1.5)
        ax.set_title(f"Hình 10. Chọn số cụm K-Means: Silhouette & Elbow (chọn k = {km['chosen_k']})")
        fig.legend(loc="upper right", bbox_to_anchor=(0.88, 0.88))
        save(fig, out, "fig10_kmeans_silhouette_elbow.png", made)

        ps = km["personas"]
        feats = ["log_total_hours", "log_num_games", "log_num_reviews", "positive_ratio"]
        lab = ["Tổng giờ chơi", "Số game sở hữu", "Số review", "Tỷ lệ khuyến nghị"]
        ang = np.linspace(0, 2 * math.pi, len(feats), endpoint=False).tolist()
        ang += ang[:1]
        fig = plt.figure(figsize=(13, 5.2))
        ax = fig.add_subplot(1, 2, 1, polar=True)
        for i, pz in enumerate(ps):
            v = [pz["z_center"][f] for f in feats]
            v += v[:1]
            ax.plot(ang, v, color=PAL[i % len(PAL)], lw=2, label=f"{pz['cluster_name_vi']} ({pz['share'] * 100:.1f}%)")
            ax.fill(ang, v, color=PAL[i % len(PAL)], alpha=.15)
        allz = [pz["z_center"][f] for pz in ps for f in feats]
        ax.set_ylim(min(allz) - 0.4, max(allz) + 0.3)
        ax.set_rlabel_position(100)
        ax.tick_params(axis="y", labelsize=7, colors=GREY)
        ax.set_xticks(ang[:-1])
        ax.set_xticklabels(lab)
        ax.set_title("Tâm cụm (z-score)", pad=18)
        ax.legend(loc="upper center", bbox_to_anchor=(0.5, -0.08), fontsize=8, ncol=1)
        ax = fig.add_subplot(1, 2, 2)
        metrics = [("median_total_hours", "Trung vị giờ chơi"), ("median_num_games", "Trung vị số game"),
                   ("median_num_reviews", "Trung vị số review")]
        x = np.arange(len(metrics))
        w = 0.8 / len(ps)
        for i, pz in enumerate(ps):
            vals = [max(pz[m], 0.5) for m, _ in metrics]
            bars = ax.bar(x + i * w - 0.4 + w / 2, vals, w, color=PAL[i % len(PAL)], label=pz["cluster_name_vi"])
            for b_, v in zip(bars, vals):
                ax.annotate(f"{v:,.0f}", (b_.get_x() + b_.get_width() / 2, v), ha="center", va="bottom", fontsize=7)
        ax.set_yscale("log")
        ax.set_xticks(x)
        ax.set_xticklabels([t for _, t in metrics])
        ax.set_title("Đặc trưng gốc theo cụm (thang log)")
        ax.legend(fontsize=8)
        fig.suptitle("Hình 11. Chân dung các cụm game thủ (K-Means)", color=NAVY, fontweight="bold")
        save(fig, out, "fig11_cluster_personas.png", made)

    with open(os.path.join(out, "README.md"), "w", encoding="utf-8") as f:
        f.write("# Biểu đồ cho báo cáo (tự sinh bởi src/report/make_figures.py)\n\n")
        extra = ["benchmark_spark_vs_mongodb.png"] if os.path.exists(os.path.join(out, "benchmark_spark_vs_mongodb.png")) else []
        for n in made + extra:
            f.write(f"- `{n}`\n\n  ![{n}]({n})\n")
    print(f"[OK] {len(made)} biểu đồ trong {out}")


if __name__ == "__main__":
    main()
