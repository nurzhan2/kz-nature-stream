"""EDA on the cleaned data + figures in figures/."""
import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from src.config import CLEAN_CSV, FIGS, MONTH_TOTALS

MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]


def describe(df):
    print(f"shape: {df.shape[0]} rows x {df.shape[1]} cols")
    print("\ndtypes:")
    print(df.dtypes.value_counts().to_string())
    num = ["latitude", "longitude", "positional_accuracy", "dist_almaty_km",
           "identifications_count", "agreement_ratio", "faves_count", "upload_delay_days"]
    print("\nnumeric stats:")
    print(df[num].describe().round(2).T.to_string())
    print("\nquality_grade:")
    print(df["quality_grade"].value_counts().to_string())
    print("\ntop 10 species/taxa:")
    print(df["common_name"].value_counts().head(10).to_string())
    print("\ntop regions (from place_guess):")
    print(df["region"].value_counts().head(8).to_string())
    print(f"\nunique observers: {df['user_login'].nunique()}, "
          f"top observer share: {df['user_login'].value_counts(normalize=True).iloc[0]:.1%}")
    print(f"threatened taxa rows: {int(df['threatened'].sum())}, introduced: {int(df['introduced'].sum())}")


def grouped(df):
    print("\nseason x group (share of season):")
    ct = pd.crosstab(df["season"], df["iconic_taxon"], normalize="index").round(2)
    print(ct.to_string())
    near = df["dist_almaty_km"] <= 50
    print(f"\nwithin 50 km of Almaty: {near.mean():.1%} of observations")
    print(df.groupby(near.map({True: "near almaty", False: "rest of KZ"}))
            .agg(obs=("obs_id", "count"),
                 research=("quality_grade", lambda s: round((s == "research").mean(), 2)),
                 species=("taxon_name", "nunique")).to_string())


def plots(df):
    FIGS.mkdir(exist_ok=True)
    sns.set_theme(style="whitegrid")
    top = df["iconic_taxon"].value_counts().head(7).index

    # 1. how busy iNaturalist is in Kazakhstan by month (all observations in API)
    mt = pd.read_csv(MONTH_TOTALS)
    fig, ax = plt.subplots(figsize=(9, 4.5))
    ax.bar(mt["month"], mt["total_results"], color="#4c8c6b")
    ax.set_xticks(range(1, 13), MONTHS)
    ax.set_title("iNaturalist observations in Kazakhstan per month, 2025")
    ax.set_xlabel("month")
    ax.set_ylabel("observations (whole API)")
    fig.tight_layout()
    fig.savefig(FIGS / "01_observations_per_month.png", dpi=150)
    plt.close(fig)

    # 2. what people photograph in each month (share inside our sample)
    share = pd.crosstab(df["month"], df["iconic_taxon"], normalize="index")[top]
    fig, ax = plt.subplots(figsize=(10, 4.8))
    sns.heatmap(share.T, annot=True, fmt=".0%", cmap="YlGn", cbar_kws={"label": "share of month"}, ax=ax)
    ax.set_xticklabels([MONTHS[m - 1] for m in share.index], rotation=0)
    ax.set_title("Which groups are observed each month (share of sample)")
    ax.set_xlabel("month")
    ax.set_ylabel("iconic taxon")
    fig.tight_layout()
    fig.savefig(FIGS / "02_month_group_heatmap.png", dpi=150)
    plt.close(fig)

    # 3. research grade share by group
    rg = (df[df["iconic_taxon"].isin(top)]
          .groupby("iconic_taxon", observed=True)["quality_grade"]
          .apply(lambda s: (s == "research").mean())
          .sort_values())
    fig, ax = plt.subplots(figsize=(8, 4.5))
    ax.barh(rg.index.astype(str), rg.values * 100, color="#d08c3c")
    ax.set_title("Research grade observations by group")
    ax.set_xlabel("research grade, %")
    ax.set_ylabel("iconic taxon")
    for y, v in enumerate(rg.values):
        ax.text(v * 100 + 1, y, f"{v:.0%}", va="center")
    fig.tight_layout()
    fig.savefig(FIGS / "03_research_grade_by_group.png", dpi=150)
    plt.close(fig)

    # 4. where observations are
    sub = df[df["iconic_taxon"].isin(top)]
    fig, ax = plt.subplots(figsize=(10, 5.5))
    sns.scatterplot(data=sub, x="longitude", y="latitude", hue="iconic_taxon",
                    s=14, alpha=0.7, ax=ax, hue_order=list(top))
    ax.scatter([76.8897], [43.2389], marker="*", s=250, c="red", label="Almaty")
    ax.scatter([71.4304], [51.1282], marker="*", s=250, c="blue", label="Astana")
    ax.set_title("Observation points in Kazakhstan, 2025")
    ax.legend(loc="upper left", fontsize=8, ncol=2)
    fig.tight_layout()
    fig.savefig(FIGS / "04_map_points.png", dpi=150)
    plt.close(fig)
    print(f"\nsaved 4 figures to {FIGS.name}/")


def run():
    df = pd.read_csv(CLEAN_CSV, parse_dates=["observed_on", "created_at"])
    describe(df)
    grouped(df)
    plots(df)


if __name__ == "__main__":
    run()
