# Dataset Source and Provenance

## Original source

| Field | Value |
|---|---|
| Dataset title (as displayed by publisher) | Retailrocket recommender system dataset |
| Publisher / owner shown on Kaggle | Roman Zykov (owner reference `retailrocket`) |
| Canonical page | https://www.kaggle.com/datasets/retailrocket/ecommerce-dataset |
| Alternate URL | https://www.kaggle.com/retailrocket/ecommerce-dataset |
| Licence (Kaggle metadata `licenseName`) | CC BY-NC-SA 4.0 (Attribution-NonCommercial-ShareAlike 4.0 International) |
| Dataset version on Kaggle | Version 2, last updated 2022-11-08T16:03:10Z |
| File used | `events.csv` only (item-properties and category-tree files were **not** downloaded) |

## How the file was obtained

The file was downloaded on **2026-12-25 (IST)** through Kaggle's own public dataset-download API endpoint,
the same route the official Kaggle CLI / `kagglehub` use for a public dataset:

```bash
curl -L -o data/raw/events_download.zip \
  "https://www.kaggle.com/api/v1/datasets/download/retailrocket/ecommerce-dataset/events.csv"
unzip data/raw/events_download.zip events.csv -d data/raw/
```

Kaggle answered with an HTTP 302 redirect to its own signed Google Cloud Storage bucket (`kaggle-data-sets`)
and served a ZIP archive containing `events.csv` (archive entry dated 2022-11-08 16:04). No login was bypassed
and no third-party re-upload was used. If this endpoint ever starts asking for a login, sign in at the canonical
page, click **Download**, and place `events.csv` at `data/raw/events.csv`.

## File fingerprint

| Property | Value |
|---|---|
| Original filename | `events.csv` |
| Size | 94,237,913 bytes (≈ 89.9 MiB) |
| SHA-256 of `events.csv` | `3745aa83238b1e6d44d8fda209807899f420084398f94ddf745f3cbcfecbf9e7` |
| SHA-256 of downloaded ZIP | `b605e916a9379585d4a0a3f3c76abe7e5be4ed178b73d969e89061a2340ae191` (33,971,694 bytes) |
| Physical lines | 2,756,102 (1 header + 2,756,101 data rows) |
| Header | `timestamp,visitorid,event,itemid,transactionid` |
| Encoding / delimiter | ASCII, comma; **no quote characters anywhere** and every data row has exactly 5 fields |

Because the file contains only numeric identifiers, event words and empty fields, with no quotes or embedded commas,
`String.split(",", -1)` parses it correctly (the `-1` keeps the trailing empty `transactionid`).

## Schema

| Column | Meaning | Observed |
|---|---|---|
| `timestamp` | Event time, Unix epoch **milliseconds** | 1430622004384 … 1442545187788 |
| `visitorid` | Anonymous (hashed) visitor identifier | 1,407,580 distinct visitors |
| `event` | `view`, `addtocart` or `transaction` | only these three values occur |
| `itemid` | Anonymous (hashed) product identifier | 235,061 distinct items |
| `transactionid` | Basket/order identifier; empty for non-transaction rows | 17,672 distinct IDs |

## Profile of the received file (independent Python standard-library scan, before any Hadoop job)

| Check | Result |
|---|---|
| Data rows | 2,756,101 |
| `view` rows | 2,664,312 |
| `addtocart` rows | 69,332 |
| `transaction` rows | 22,457 |
| Blank rows / malformed field counts / non-numeric IDs / unknown event types | 0 / 0 / 0 / 0 |
| Transaction rows without `transactionid` | 0 |
| Non-transaction rows carrying a `transactionid` | 0 |
| Date range (UTC) | 2015-05-03 03:00:04.384 → 2015-09-18 02:59:47.788 (≈ 4.5 months) |
| Distinct (visitor, transaction) baskets | 17,672 (each transaction ID belongs to exactly one visitor) |
| Item rows repeated inside the same basket | 134 (deduplicated for pair generation) |
| Largest visitor history / largest basket | 7,757 events / 31 distinct items |

These figures agree with the publisher's description (2,756,101 events: 2,664,312 views, 69,332 add-to-carts,
22,457 transactions, 1,407,580 visitors). The Hadoop jobs recount everything themselves with counters; nothing is hard-coded.

## Scope used in this project

* **Full file.** All 2,756,101 rows were loaded into HDFS and analysed. No sampling or visitor subset was used.
* Duplicate event rows are kept (repeat views/cart actions are real behaviour). Only item IDs inside one purchase
  basket are deduplicated, and only for product-pair generation.

## Important limitations of the data

* All identifiers are hashed. There are no product names, brands, prices, revenue, customer identities or
  reasons for abandonment, and this project does not invent any of them.
* A `transaction` row is one purchased **item line**, not one order: several rows can share a `transactionid`.
* There is no session ID in the data; sessions are derived with a 30-minute inactivity rule (an assumption).
* Data starts and ends abruptly, so sessions at the edges of the window may be incomplete.

## Licence obligations

CC BY-NC-SA 4.0 allows non-commercial use with attribution, and derivatives must be shared alike.
This academic project credits Retailrocket / Kaggle as above. The raw `events.csv` and session-level outputs are kept
out of Git (`.gitignore`). Only small aggregate CSVs (daily totals and item-ID pair counts) would be published,
under the same licence and with this attribution.
