# Medicare Part D Prescriber Pipeline (Databricks)

A bronze/silver/gold lakehouse pipeline built on CMS's **Medicare Part D Prescribers by Provider and Drug** data (data year 2024), ending in a star schema for Power BI.

The gold fact table holds **28,023,892 rows** (one per prescriber, drug, and year), and its total drug cost of **$226,740,902,130.59** reconciles to the silver layer to the cent. CMS excludes prescriber-drug pairs with fewer than 11 claims, so totals cover reported prescribing only, not all Part D spending. Every layer is guarded by assertions that stop the pipeline instead of letting a bad table through.

**Stack:** Databricks Free Edition, Unity Catalog, Delta Lake, PySpark, SQL. Power BI reporting is in progress.

---

## Setup

1. Download the full 2024 CSV of *Medicare Part D Prescribers by Provider and Drug* from data.cms.gov (link under Sources).
2. Rename it `Medicare_Part_D_Prescribers_2024.csv`. The loader reads `data_year` from the filename.
3. Run 01_setup, upload the file to the cms.bronze.raw_files volume, then rerun Cells 3–4 to confirm the upload and preview the file.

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

Run the notebooks in order (`03_profile_bronze` is exploratory and can be skipped). The pipeline currently loads one data year, 2024. data_year is taken from the filename and carried through to the gold grain. Supporting more years needs two changes: the loader must read every file in the volume and append rather than overwrite, and dim_prescriber must pick one name and city per NPI (for example, from the latest year), since prescribers move. If the second change were skipped, the gold uniqueness check would fail rather than double-count.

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

## What the report shows

The Power BI report in `PowerBI/` reads the gold schema in Import mode and reconciles to Databricks to the cent ($226,740,902,130.59). The money columns use Power BI's fixed-decimal type so the sum stays exact.

- **Spending is concentrated.** 10 of 3,159 drugs account for 34% of spending in the 50 states and DC ($75.2bn of $223.5bn). The top 10 of 183 specialties account for 78%.
- **Nurse practitioners are the largest prescribing specialty by cost** (about $37bn), ahead of internal medicine and family practice.
- **Volume and price are different stories.** Eliquis leads total cost at a relatively low cost per claim. Revlimid costs about $17K per claim.
- **Dental prescribing is short and cheap:** 8.4 days and $4.55 per claim, against 52.7 days and $154 for all other specialties. The largest dental drug costs are antibiotics (amoxicillin first) and opioid combinations.
- **Cost per claim by state** ranges from about $106 to $204.

---

## Next

- Security and performance
- Extend the bronze loader to ingest multiple data years.

**Sources:**
- Data: [CMS Medicare Part D Prescribers by Provider and Drug](https://data.cms.gov/provider-summary-by-type-of-service/medicare-part-d-prescribers/medicare-part-d-prescribers-by-provider-and-drug)
- Data dictionary (RY22 edition; same 22-column layout as 2024): [CMS data dictionary](https://data.cms.gov/sites/default/files/2022-07/MUP_DPR_RY22_20220715_DD_PRV_Drug.pdf)
- Methodology (suppression flags and state codes): [CMS Part D Prescriber methodology](https://www.cms.gov/files/document/part-d-prescriber-puf-methodology.pdf)
