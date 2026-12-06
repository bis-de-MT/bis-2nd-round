Gold

```mermaid
erDiagram
    DIM_PRODUCTS ||--o{ FACT_ORDERS : "product_key"
    DIM_CUSTOMERS ||--o{ FACT_ORDERS : "customer_key"
    DIM_CUSTOMERS {
        string customer_key PK "generated"
        string customer_id
        string country
    }
    DIM_PRODUCTS {
        string product_key PK "generated"
        string stock_code
        decimal unit_price
        string description 
    }
    FACT_ORDERS {
        string line_key PK "generated" 
        string product_key
        string customer_key
        string invoice_no 
        string line_type "cancellation, correction, ..."
        decimal line_amount
        int quantity
        datetime invoice_date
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
      * we're still left with 437 duplications.
      * if no capitalized description, fall back to lowest price available. I understand this choice is arbitrary but with the time available I have not enough business context to make a more substantiated choice, at least it's deterministic

| Issue                                            | Decision                                                                                                                                                                                                                                       | Rows affected |
| ------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------- |
| Repeated identical order lines                   | remove them. Quantity exists and assumption is those are duplicated exports.                                                                                                                                                                   | 5429          |
| Several prices per stock code                    | Keep one with aforementioned logic                                                                                                                                                                                                             |               |
| Customers with two countries                     | Keep one country. Alphabetical order                                                                                                                                                                                                           |               |
| Order lines without a customer                   | Replace nulls with "unknown". We keep those lines.                                                                                                                                                                                             |               |
| Line types (sale, cancellation, adjustment, fee) | 1. when C*  --> cancellation <br />2. when No C prefix and negatie quantity --> internal adjustmenet <br />3. when A* --> Adjustement <br />4. when No prefix, negative quantity and product in [postage, carriage, bank charges] --> Fees |               |
| Corrupt timestamps                               | Not kept.                                                                                                                                                                                                                                      | 2             |
