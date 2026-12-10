# Power BI guide – BEBRAS report

> Menu names below match the **English** Power BI Desktop interface. Table, column and measure names stay as they are
> in the data model (French), since that is what you will see in the *Data* pane.

## 1. Load the data

**Option A – right now, without Databricks**: `tools/run_local.py` writes every table to `local_out/`, then
`python tools/export_powerbi.py` copies **only the 15 report tables** into `powerbi/data/` (no bronze/silver/dq tables to sort through).
The **Parquet** connector asks for a URL, so local files are loaded with a **blank query** instead (once per table):

1. Home → **Transform data** (opens the Power Query Editor).
2. Home → **Manage Parameters** → **New Parameter**: Name `DossierGold`, Type **Text**,
   Current Value = full path of the folder, e.g. `C:\...\Projet\powerbi\data` (no trailing `\`) → OK.
3. Home → **New Source** → **Blank Query**. In the formula bar, paste:
   ```powerquery
   = Parquet.Document(File.Contents(DossierGold & "\dim_annee.parquet"))
   ```
   then rename the query (right pane, *Query Settings* → Name) to `dim_annee`.
4. Repeat step 3 for the other 13 tables: right-click the query → **Duplicate**, change the file name in the formula, rename.
   (`gold_cluster_etablissement.parquet` only appears once the clustering notebook 06 has run.)
5. Home → **Close & Apply**.

If a teammate's folder is elsewhere, only `DossierGold` changes. ⚠️ Do not use the **Folder** connector: it *combines* every file into one table.

**Option B – final version (defense)**: Home → **Get data** → **More…** → **Azure Databricks** (also works with Databricks Free Edition).
* Databricks: *SQL Warehouses* → the serverless warehouse → *Connection details* → copy **Server hostname** and **HTTP path**.
* Authentication: *Personal Access Token* (Databricks → avatar → Settings → Developer → Access tokens).
* Navigator: catalog `workspace` → schema `bebras` → tick the `dim_*`, `fact_*`, `gold_*` tables. Data Connectivity mode: **Import** (small volume).

Tables to load: `dim_annee`, `dim_etablissement`, `dim_equipe`, `dim_candidat`, `dim_task`, `dim_competence`,
`fact_participation_equipe`, `fact_resultat_task`, `fact_competence`, `fact_connectivite`,
`gold_profil_etablissement`, `gold_priorite_etablissement`, `gold_cluster_etablissement`, `gold_profil_region`, `gold_qualite_controles`.

## 2. Model (Model view)

First turn off automatic relationships: File → **Options and settings** → **Options** → *Current File* → **Data Load** →
untick **Autodetect new relationships after data is loaded**. Then create them by hand (Model view → **Manage relationships** → **New**):

| From (one side) | To (many side) | Key | Cross filter direction |
|---|---|---|---|
| dim_etablissement | fact_participation_equipe, fact_resultat_task, fact_competence, fact_connectivite | etablissement_sk | Single |
| dim_annee | the 4 fact tables | annee_sk | Single |
| dim_equipe | fact_participation_equipe, fact_resultat_task, fact_competence | equipe_sk | Single |
| dim_task | fact_resultat_task, fact_competence | task_sk | Single |
| dim_competence | fact_competence | competence_sk | Single |
| dim_equipe | dim_candidat | equipe_sk | Single |
| dim_etablissement | gold_profil_etablissement, gold_priorite_etablissement, gold_cluster_etablissement | etablissement_sk | Set cardinality to **Many to one** + **Single** (dim → gold). Power BI forces *Both* on One to one, which would let a gold table filter the whole model |

⚠️ **Do not link** `dim_equipe[etablissement_sk]` or `dim_candidat[etablissement_sk]` to `dim_etablissement`:
that would create two filter paths to the facts (ambiguity). The fact tables already carry `etablissement_sk` → pure star schema.
`gold_profil_region` and `gold_qualite_controles` stay **unconnected** (they have their own slicers).

Good practices to show the jury:
* Hide every `*_sk` column and the raw fact columns (right-click → **Hide in report view**): users only work with measures.
* **Geography** hierarchy in `dim_etablissement` (right-click `pays` → **Create hierarchy**): pays › region › gouvernorat › ville › nom_etablissement.
* **Skills** hierarchy in `dim_competence`: categorie_sr › sous_competence_sr › competence.
* `latitude` / `longitude`: Column tools → **Data category** → *Latitude* / *Longitude* (for maps).
* Sort `dim_competence[competence]` by `ordre` (Column tools → **Sort by column**).
* Measures: Home → **Enter data** → create an empty table `_Mesures`, then paste each measure from `powerbi/mesures.dax`
  (Modeling → **New measure**). Formats: `Taux *` and `% *` as **Percentage** with 1 decimal, scores with 1 decimal.

## 3. Pages (one per decision-maker)

Shared slicers (synced via View → **Sync slicers**): **Region**, **Governorate**, **School type**, **Zone**.

### P1 – National view (National manager) — @Daehkcarc-sys
* **Card** visuals: Nb Candidats · Nb Equipes · Nb Etablissements Participants · Score Moyen Equipe · Score Median Equipe.
* Histogram: right-click `fact_participation_equipe[score_total]` → **New group** (Bin, size 25) → column chart of bins × Nb Equipes.
* **Map** (bubbles): latitude/longitude (governorate), Bubble size = Nb Candidats, color = Score Moyen Equipe.
* Bar chart: Score Moyen Equipe by region with **drill down** to governorate → school; constant line (Analytics pane) = Score Moyen National.
* Two Top 10 / Bottom 10 team tables (`dim_equipe[id_equipe]`, school, score) — visual-level filter `Rang Equipe (desc) <= 10` / `(asc) <= 10`.
* "Schools needing support" table: Ecart Score vs National, **Conditional formatting** → red when < 0.

### P2 – My school vs similar schools (School director) — @Daehkcarc-sys
* School slicer with **Single select** turned on (Format → Slicer settings → Selection).
* Cards: Score Moyen Equipe, Score Moyen Etab Similaires, Ecart Score vs National, priority class, cluster.
* Clustered bar chart by skill: Taux Maitrise vs Taux Maitrise Etab Similaires (≈ radar).
* Skills table: Ecart vs Similaires (pts) + Competence A Renforcer (conditional formatting **Icons**).

### P3 – Tasks (Teaching expert) — @Daehkcarc-sys
* Sorted bar chart: Taux Reussite by task (hardest at the top), tooltip = % Echec / % Reussite Totale.
* **Matrix** task × region with **Conditional formatting → Background color** (heat map) on Taux Reussite.
* Table school × task filtered on `Etab En Difficulte = 1`.

### P4 – CT skills & scientific reasoning — @Daehkcarc-sys
* Bar chart: Taux Maitrise by skill (sorted), average line from the Analytics pane.
* Matrix governorate × skill (heat map) → compare profiles.
* **Decomposition tree**: Taux Maitrise by categorie_sr › sous_competence_sr › competence.
* **Scatter chart** (extension 1): `gold_profil_etablissement[indice_ct]` vs `[indice_sr]`, Legend = region.
* Table of schools with `profil_desequilibre = True`, with `competence_la_plus_faible`.

### P5 – Digital environment (Digital transformation manager) — @Maryem-jawedi
* **Year** slicer (dim_annee) — default 2017.
* Cards: Nb Etab Connectes · Nb Etab Non Connectes · Nb Etab Connexion Inconnue · % Bonne Connectivite · % Couverture 4G.
* **100% stacked bar chart**: coverage by region (meilleure_couverture in Legend).
* Table: schools with `etat_connectivite = "Mauvaise"`.
* Bar chart: Score Moyen Equipe by `dim_etablissement[etat_connectivite]` + card Ecart Score Bonne vs Mauvaise.
* Scatter chart on `gold_profil_region`: X = pct_bonne_connectivite, Y = score_moyen_equipe, Legend = quadrant,
  X/Y constant lines (Analytics pane) = national averages → "low performance + low infrastructure" regions bottom-left.

### P6 – Over time (National manager) — @Maryem-jawedi
* Clustered bar chart by region: % Bonne Connectivite 2016 vs 2017, plus a Tendance Region column.
* Card: Nb Etab Suivis 2 Annees (= 9) — table of those schools with their status each year.
* **Text box** "Data limitations": scores only exist for 2018; 2016/2017 connectivity covers mostly different schools
  → score trends cannot be measured, connectivity trends are indicative only (9 schools followed).

### P7 – Priorities & segmentation (extensions 2 and 3) — @Daehkcarc-sys + @Maryem-jawedi (clusters)
* Ranked table from `gold_priorite_etablissement` (rank, index, weakest skill, connectivity).
* Map: schools colored by priority class.
* Scatter chart taux_reussite × coef_variation_ct, Legend = `libelle_cluster`.

### P8 – Data quality
* Cards: Nb Regles Qualite, % Regles OK. Table of `gold_qualite_controles` (notebook, rule, status, value, detail).

## 4. Interactions
* Select a visual → Format → **Edit interactions**: on P2 the school slicer must **not** filter the "similar / national" visuals (click the ⦸ icon).
* Report page tooltips: hidden page "Info établissement" (Format page → Page information → **Allow use as tooltip**) used on cards and tables.
* Page navigation buttons (Insert → **Buttons** → Navigator → Page navigator) + a "reset filters" bookmark (View → **Bookmarks**).
