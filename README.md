# bis-2nd-round

## Setup

1. Requires Java 17 (for Spark) and [uv](https://docs.astral.sh/uv/).
2. `uv sync`
3. `uv run pre-commit install` # optional: runs ruff on every commit
4. `uv run pytest` to see results of all the tests I wrote
5. `uv run main.py` to run the pipeline end to end. Queries results should display in the terminal


```
INFO:pipeline.queries:Top 10 countries by number of customers                 
+--------------+-----------+-------------+
|       country|n_customers|customers_pct|
+--------------+-----------+-------------+
|United Kingdom|       3950|        90.35|
|       Germany|         95|         2.17|
|        France|         87|         1.99|
|         Spain|         29|         0.66|
|       Belgium|         24|         0.55|
|      Portugal|         19|         0.43|
|   Switzerland|         19|         0.43|
|         Italy|         15|         0.34|
|       Finland|         12|         0.27|
|       Austria|         11|         0.25|
+--------------+-----------+-------------+

INFO:pipeline.queries:Revenue distribution by country
+--------------------+-----------+----------------+
|country             |revenue    |sales_volume_pct|
+--------------------+-----------+----------------+
|United Kingdom      |10529152.33|75.23           |
|Unknown             |1177949.53 |8.42            |
|Netherlands         |507277.29  |3.62            |
|EIRE                |336672.47  |2.41            |
|Germany             |303508.82  |2.17            |
|France              |276386.11  |1.97            |
|Australia           |215726.51  |1.54            |
|Sweden              |98329.19   |0.70            |
|Japan               |73119.88   |0.52            |
|Switzerland         |70368.40   |0.50            |
|Spain               |66281.17   |0.47            |
|Belgium             |57912.80   |0.41            |
|Norway              |50818.00   |0.36            |
|Portugal            |40064.34   |0.29            |
|Finland             |27076.26   |0.19            |
|Channel Islands     |22748.47   |0.16            |
|Austria             |22667.58   |0.16            |
|Italy               |18682.56   |0.13            |
|Denmark             |16940.23   |0.12            |
|Cyprus              |13580.02   |0.10            |
|Singapore           |12809.03   |0.09            |
|Israel              |10029.57   |0.07            |
|Poland              |8546.71    |0.06            |
|USA                 |7227.74    |0.05            |
|Canada              |7161.03    |0.05            |
|Iceland             |4855.06    |0.03            |
|Unspecified         |4485.38    |0.03            |
|Greece              |3720.94    |0.03            |
|United Arab Emirates|2264.64    |0.02            |
|Malta               |2169.94    |0.02            |
|Lithuania           |1836.10    |0.01            |
|Czech Republic      |1662.92    |0.01            |
|European Community  |1511.36    |0.01            |
|Lebanon             |973.85     |0.01            |
|RSA                 |845.95     |0.01            |
|Brazil              |790.55     |0.01            |
|Bahrain             |519.44     |0.00            |
|Saudi Arabia        |188.28     |0.00            |
+--------------------+-----------+----------------+

INFO:pipeline.queries:Average unit price against sales volume
+--------------------+
|         correlation|
+--------------------+
|-0.00126373994816...|
+--------------------+

INFO:pipeline.queries:Top 3 price drops in the last month
+----------+------------------+-----------+-------------------+---------------+
|stock_code|current_unit_price|latest_date|previous_unit_price|unit_price_drop|
+----------+------------------+-----------+-------------------+---------------+
+----------+------------------+-----------+-------------------+---------------+
```

## How I worked

- I spent roughly 6-7hours in different sessions
- not a single line of code you see was generated with AI. The good, the bad and the ugly is product of my own
- I asked an AI for suggestions on syntax and optimizations and provide me feedback

## Repo structure

* **analysis/**
  * **model.md** contains the simple mermaid star schema and decisions table
  * **notes.ipynb** contains my EDA
  * **notes.md** contains findings while exploring data in notes.ipynb
  * **data_quality.md** contains implemented rules and rules I'd add
* **pipeline/** contains the raw, silver, gold code and the 4 queries
* **tests/** contains the tests
* **main.py** calls the wrappers and execute the entire pipeline end to end
