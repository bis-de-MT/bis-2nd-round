Gold

```mermaid
erDiagram
    dim_product ||--o{ fact_order_line : "product_key"
    dim_customer ||--o{ fact_order_line : "customer_key"
    dim_customer {
        string customer_key PK "generated"
        string customer_id
        string country
        bool has_multiple_countries
    }
    dim_product {
        string product_key PK "generated"
        string stock_code
        decimal unit_price
        string description 
        string product_type
      
    }
    fact_order_line {
        string line_key PK "generated" 
        string product_key
        string customer_key
        string invoice_no 
        string line_type "debt adjustmenent, cancellation, stock adjustment, fees"
        decimal line_amount
        int quantity
        decimal unit_price
        timestamp invoice_ts
    }
```

* One row in fact orders corresponds to one row per product line on an invoice.
* Customers:
  * Needed one or multiple deduplication rules such as first country in alphabetical order
  * Null customers become "Unknown"
* Products: to unequivocally have one unit price per product, following steps must be taken:
  * upper case to all stock codes
  * if variant stock code has different unit price:
    * take the one with non-null description
    * if this doesn't solve:
      * take the upper case descriptions
      * take the first row in alphabetical order, then the lower price
      * if no capitalized description, fall back to lowest price available. I understand this choice is arbitrary but with the time available I have not enough business context to make a more substantiated choice, at least it's deterministic

| Issue                                            | Decision                                                                                                                                                                                                                          | Rows affected |
| ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| Repeated identical order lines                   | remove them. Quantity exists and assumption is those are duplicated exports.                                                                                                                                                      | 5429          |
| Several prices per stock code                    | Keep one with aforementioned logic                                                                                                                                                                                                |               |
| Customers with two countries                     | Keep one country. Alphabetical order                                                                                                                                                                                              | 8             |
| Order lines without a customer                   | Replace nulls with "unknown". We keep those lines.                                                                                                                                                                                |               |
| Line types (sale, cancellation, adjustment, fee) | In order:<br />1. when A* --> *debt adjustment*<br />2. when C*  --> *cancellation*<br />3. when negative quantity --> *stock adjustment*<br />4. when product in FEE_CODES list --> *fees*<br />5. otherwise *sale* |               |
| Corrupt timestamps                               | Not kept.                                                                                                                                                                                                                         | 2             |
