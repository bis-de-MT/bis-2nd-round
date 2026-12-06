from pipeline.silver import clean_customers, clean_orders, reject_customers


def test_clean_customers(spark):
    df = spark.createDataFrame(
        [
            ("1", "Germany"),
            ("1", "Switzerland"),
            ("2", "Spain"),
            (None, "Italy"),
            ("  ", "Portugal"),
        ],
        "customer_id string, country string",
    )

    clean_df = clean_customers(df)
    rows = sorted(
        (r.customer_id, r.country, r.duplicated_country) for r in clean_df.collect()
    )
    assert rows == [(1, "Germany", True), (2, "Spain", False)]


def test_rejected_customers(spark):

    df = spark.createDataFrame(
        [
            ("1", "Germany"),
            ("2", "Switzerland"),
            ("3", "Spain"),
            (None, "Italy"),
            ("  ", "Portugal"),
        ],
        "customer_id string, country string",
    )

    rejected_df = reject_customers(df)
    rows = {(r.customer_id, r.country) for r in rejected_df.collect()}
    assert rows == {(None, "Italy"), ("  ", "Portugal")}


def test_clean_orders(spark):

    df = spark.createDataFrame(
        [
            ("C100", "ABC", "-1", "01/01/2020 10:10", "123"),
            ("100", "ABD", "3", "01/01/2020 10:11", "124"),
            ("A900", "ZZZ", "3", "01/01/2020 10:12", None),
            ("155", "XYZ", "-5", "01/01/2020 10:13", None),
            ("199", "POST", "2", "01/01/2020 10:14", None),
            ("C200", "POST", "-2", "01/01/2020 10:15", None),
            ("C200", "POST", "-2", "01/01/2020 10:15", None),
        ],
        "invoice_no string, stock_code string, quantity string, invoice_date string, customer_id string",
    )
    clean_df = clean_orders(df)
    rows = {r.invoice_no: r.line_type for r in clean_df.collect()}
    assert rows == {
        "C100": "cancellation",
        "100": "sale",
        "A900": "debt adjustment",
        "155": "stock adjustment",
        "199": "fees",
        "C200": "cancellation",
    }

    assert clean_df.count() == 6
