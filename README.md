# Medicare Part D Prescriber Pipeline (Databricks + Power BI)

A bronze/silver/gold lakehouse pipeline built on CMS's **Medicare Part D Prescribers by Provider and Drug** data (data year 2024), ending in a star schema and a Power BI report built on it.

![Overview page of the Power BI report](PowerBI/Overview%2C%20unfiltered.png)

The gold fact table holds **28,023,892 rows** (one per prescriber, drug, and year), and its total drug cost of **$226,740,902,130.59** reconciles to the silver layer to the cent. CMS excludes prescriber-drug pairs with fewer than 11 claims, so totals cover reported prescribing only, not all Part D spending. Every layer is guarded by assertions that stop the pipeline instead of letting a bad table through.

**Stack:** Databricks Free Edition, Unity Catalog, Delta Lake, PySpark, SQL, Power BI Desktop (DAX, Power Query).

**Jump to:** [Pipeline](#pipeline) · [Data quality gates](#data-quality-gates) · [Power BI walkthrough](#power-bi-walkthrough) · [What the report shows](#what-the-report-shows)

---

## Setup

1. Download the full 2024 CSV of *Medicare Part D Prescribers by Provider and Drug* from data.cms.gov (link under Sources).
2. Rename it `Medicare_Part_D_Prescribers_2024.csv`. The loader reads `data_year` from the filename.
3. Run `01_setup`, upload the file to the `cms.bronze.raw_files` volume, then rerun Cells 3–4 to confirm the upload and preview the file.
4. Run the remaining notebooks in order, then open the report (see [Open the report yourself](#open-the-report-yourself)).

---

## Pipeline

| Notebook | Layer | What it does |
| --- | --- | --- |
| `01_setup` | Setup | Creates the `cms` catalog, the `bronze` / `silver` / `gold` schemas, and a volume for the raw CSV. |
| `02_bronze_load` | Bronze | Loads the CSV into a Delta table (491 MB) as-is, with lineage columns. |
| `03_profile_bronze` | Bronze | Profiles the raw data in SQL and PySpark. The results drive every silver decision. |
| `04_silver` | Silver | Types and renames columns per the CMS data dictionary, decodes suppression flags, and checks the result. |
| `05_reference` | Silver | Builds state and specialty lookup tables, each with its own checks. |
| `06_gold` | Gold | Builds the star schema and reconciles it back to silver. |

Run the notebooks in order (`03_profile_bronze` is exploratory and can be skipped). The pipeline currently loads one data year, 2024. `data_year` is taken from the filename and carried through to the gold grain. Supporting more years needs two changes: the loader must read every file in the volume and append rather than overwrite, and `dim_prescriber` must pick one name and city per NPI (for example, from the latest year), since prescribers move. If the second change were skipped, the gold uniqueness check would fail rather than double-count.

---

## Gold star schema

```mermaid
erDiagram
    fact_prescriber_drug }o--|| dim_prescriber : prescriber_npi
    fact_prescriber_drug }o--|| dim_drug : drug_key
    fact_prescriber_drug }o--|| dim_state : state_code
    fact_prescriber_drug }o--|| dim_specialty : specialty

    fact_prescriber_drug {
        int data_year
        string prescriber_npi
        bigint drug_key
        string state_code
        string specialty
        bigint total_claims
        decimal total_30day_fills
        bigint total_day_supply
        decimal total_drug_cost
        bigint total_beneficiaries
        boolean beneficiaries_suppressed
    }
    dim_prescriber {
        string prescriber_npi
        string prescriber_name
        boolean is_organization
        string prescriber_city
    }
    dim_drug {
        bigint drug_key
        string brand_name
        string generic_name
    }
    dim_state {
        string state_code
        string state_name
        string area_type
    }
    dim_specialty {
        string specialty
        string specialty_group
    }
```

- **Grain:** one fact row per data year × prescriber × drug.
- **Drug key:** a deterministic `xxhash64` of brand name and generic name. Because of that, the fact table computes its key without joining to `dim_drug`. Uniqueness is verified, so there are no hash collisions across the 3,159 drug pairs.
- **The 65+ columns are deliberately left out of gold.** They stay in silver, but they are suppressed too heavily to report on (see below).

---

## Data quality gates

Each check is an `assert`, so a failure stops the run.

| Layer | Check |
| --- | --- |
| Bronze | The file header matches the expected 22 columns exactly. No row is malformed: rows that fail to parse are captured in `_corrupt_record` and fail the run. |
| Silver | The row count matches bronze. No row falls under CMS's 11-claim floor. 30-day fills sit between claims and 12× claims. Each suppression flag agrees with whether its value is NULL. No NULL keys. |
| Reference | One row per state code and per specialty. Every state code in the data maps to the lookup. Every hand-listed dental specialty exists in the data. Any dental-sounding label nobody has reviewed raises an alarm. |
| Gold | Every dimension has unique keys (a duplicate would double-count cost in Power BI). No fact row is missing its dimension (it would show up as "(Blank)"). The grain is unique. Total drug cost matches silver to the cent. |

---

## What the data revealed

- **Suppression drives the metric choice.** CMS hides counts between 1 and 10. Total beneficiaries are suppressed on 54.5% of rows. For ages 65+, beneficiary counts are hidden on 88% and claim totals on 44%. The analysis is therefore built on claims and cost, which are never suppressed.
- **Suppressed means NULL, never 0.** Silver keeps hidden values as NULL and records why they were hidden: either the value itself is 1 to 10 (`*`), or the hidden under-65 portion is 1 to 10, so showing the 65+ value would let anyone work it out by subtraction (`#`).
- **The data dictionary contradicted itself** about which flag controls which 65+ field. Querying the data settled it: `GE65_Sprsn_Flag` governs 65+ claims, cost, and days' supply, and `GE65_Bene_Sprsn_Flag` governs the 65+ beneficiary count. This is now enforced by an assertion in silver.
- **Pattern matching failed in both directions.** `LIKE '%dent%'` matched "Student" and "Independent", and `'%oral%'` matched "Behavioral". It also missed Prosthodontics, Periodontics, and Maxillofacial Surgery. Dental membership is now an explicit, reviewed list of 15 labels, with a broader-pattern alarm that fails on any dental-looking label nobody has reviewed. That alarm caught the three misses.
- **A state code was missing from the lookup.** The join-coverage check failed on `FM`, the Federated States of Micronesia. It is a freely associated state where U.S. postal codes and some federal programs apply. The lookup now covers every code CMS documents plus the three freely associated states (Micronesia, the Marshall Islands, Palau), not just the codes that appear in this year's data.
- **A NULL specialty created an empty lookup entry**, since `SELECT DISTINCT` keeps NULL as a value and a NULL key never joins. Silver now fills it with `'Not Reported'`.
- **Some FIPS codes aren't numeric** (`9A` through `9E`), so `state_fips` stays a string.

---

## Power BI walkthrough

The report is saved as a Power BI Project in [`PowerBI/`](PowerBI), so the model, measures, and page layouts are readable as text. The imported data is not in the repo.

### 1. Connect to the gold schema

Power BI reads only `cms.gold`, in **Import** mode. DirectQuery would send a query to a 2X-Small warehouse on every click, and the source data changes once a year, so a live connection adds cost without adding anything.

The warehouse hostname and HTTP path are Power Query parameters (`DatabricksHost`, `DatabricksHttpPath`). All five tables use them, so pointing the report at another workspace means changing two values.

### 2. Reconcile to Databricks

The first check after loading was whether total drug cost still matched. It came back as `226740902130.59003`. Power BI had imported an exact `DECIMAL(18,2)` column as floating point, and tiny rounding errors added up across 28 million rows. Changing the column to **Fixed decimal number** brought the total back to exactly **$226,740,902,130.59**.

### 3. Shape the model

![Model view: one fact table and four dimensions](PowerBI/Model%20view.png)

- **Four many-to-one relationships, all single-direction.** Filters flow from each dimension to the fact table and never back.
- **The fact table's keys are hidden**, so every slicer and axis uses the dimension's copy. A slicer built on the fact table's copy would not filter the dimension.
- **The raw number columns are hidden too.** Totals can only come from a defined measure. This matters most for `total_beneficiaries`: summing it would count a patient once per drug and skip the 54.5% of rows CMS suppressed.
- **Two hierarchies** (area type → state, specialty group → specialty) support drilling down.

### 4. Write the measures

All 18 measures live in a [`_Measures`](PowerBI/CMS_PartD.SemanticModel/definition/tables/_Measures.tmdl) table. Three examples:

**Ratios are measures, not columns.** This divides total cost by total claims at whatever level is on screen. A calculated column would produce 28 million row-level ratios that can't be meaningfully added up.

```dax
Cost per Claim = DIVIDE ( [Total Drug Cost], [Total Claims] )
```

**Percent of total removes one filter, not all of them.** Only the specialty filter is cleared, so a state or drug selection still applies.

```dax
% of Drug Cost =
DIVIDE (
    [Total Drug Cost],
    CALCULATE ( [Total Drug Cost], REMOVEFILTERS ( dim_specialty ) )
)
```

**Rank recalculates within the current selection.** Choosing Dental restarts the ranking at 1 among dental drugs, and `ISINSCOPE` keeps a meaningless rank off the total row.

```dax
Drug Cost Rank =
IF (
    ISINSCOPE ( dim_drug[Brand Name] ),
    RANKX ( ALLSELECTED ( dim_drug ), [Total Drug Cost], , DESC, DENSE )
)
```

Other measures write the chart subtitles, such as "These 10 Drugs: $75.2bn of $223.5bn (34%)", so the text updates with every filter.

### 5. Build the Overview page

The Overview page (top of this README) answers where the money goes, on which drugs, and who prescribes them.

- **The map shows cost per claim, not total cost.** Total cost would mostly show which states have the most people.
- **Bar length and bar color show different things.** Length is total cost and color is cost per claim, which separates drugs that are costly because of volume (Eliquis) from drugs that are costly per prescription (Revlimid).
- **Clicking a state filters the bar charts instead of highlighting them.** The top 10 becomes that state's own top 10, not the national list with a portion shaded.
- **Hovering over a state opens a custom tooltip page** with its totals and top five drugs.

![Overview filtered to Texas, with the state tooltip open](PowerBI/The%20map%20tooltip%20on%20a%20state%20%28Texas%29.png)

### 6. Build the Dental vs Other page

This page compares dental prescribers with everyone else. "Other" means all non-dental *prescribers*, not non-dental drugs.

![Dental vs Other with amoxicillin selected](PowerBI/Dental%20vs%20Other%2C%20with%20Amoxicillin%20selected.png)

- **A Dental / Other switch** changes the charts and the page title. The small table at the top ignores the switch, so both groups are always visible side by side.
- **Selecting a drug compares the two groups on that drug alone.** Amoxicillin is selected above.
- **Chart and Table buttons** use bookmarks to swap two visuals in the same space. The bookmarks save only what is visible, so using them doesn't reset any filters.
- **Right-clicking a drug drills through** to a Drug Detail page listing its prescribers and specialties, with the current filters carried over.

### 7. Test security and performance

- **Row-level security:** a sample `Texas` role filters `dim_state`, and the relationships carry that filter to the fact table. Viewed as that role, the report totals $15.7bn, the same figure as selecting Texas on the map. The role also applied to queries written directly against the model.
- **Performance Analyzer:** with the data already cached, the whole Overview page refreshes in about 0.14 seconds. The slowest visuals are the two Top 10 bar charts, at about 134 ms each, and only about 10 ms of that is the DAX query. No tuning was needed.
- **DAX queries:** the queries used to check results are saved in [`DAXQueries/`](PowerBI/CMS_PartD.SemanticModel/DAXQueries).

### Open the report yourself

1. Run the notebooks so that `cms.gold` exists in your own Databricks workspace.
2. Clone this repo and open `PowerBI/CMS_PartD.pbip` in Power BI Desktop (Windows only).
3. Go to **Transform data → Edit parameters** and enter your SQL warehouse's hostname and HTTP path.
4. Sign in to Databricks when prompted, then click **Refresh**.

---

## What the report shows

The report opens with Area Type set to State, so these figures cover the 50 states ($223.5bn of the $226.7bn total) unless noted.

- **Spending is concentrated.** The top 10 brand names account for 34% of spending ($75.2bn), out of more than 3,000. The top 10 of 183 specialties account for 78%.
- **Nurse practitioners are the largest prescribing specialty by cost** (about $37bn), ahead of internal medicine and family practice.
- **Volume and price are different stories.** Eliquis has the highest total cost at under $1,000 per claim. Revlimid also makes the top 10, at about $17,000 per claim.
- **Cost per claim varies by state**, from about $106 to $204.
- **Dental prescribing is short and cheap.** It averages 8.4 days and $4.55 per claim, against 52.7 days and $154.46 for everyone else (all areas).
- **That gap looks like a difference in drugs, not in price.** For amoxicillin alone, the two groups are close: $2.85 per claim for dental prescribers and $3.27 for others.
- **Dental prescribers write about 69% of the reported amoxicillin claims.** The true share is probably lower, since CMS drops prescribers with fewer than 11 claims for a drug, which likely removes more occasional prescribers than dentists.

---

## Next

- Extend the bronze loader to ingest multiple data years, which would allow year-over-year measures.
- Add a brand/generic flag from a reliable source such as FDA data. Matching brand name to generic name mislabels drugs like Acetaminophen-Codeine.
- Replace the sample `Texas` role with dynamic row-level security based on the signed-in user.

**Sources:**
- Data: [CMS Medicare Part D Prescribers by Provider and Drug](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug)
- Data dictionary (RY22 edition; same 22-column layout as 2024): [CMS data dictionary](https://data.cms.gov/sites/default/files/2022-07/MUP_DPR_RY22_20220715_DD_PRV_Drug.pdf)
- Methodology (suppression flags and state codes): [CMS Part D Prescriber methodology](https://www.cms.gov/files/document/part-d-prescriber-puf-methodology.pdf)
