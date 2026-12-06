Rules I've enforced per layer and decisions

| Rule                            | Layer  | On failure                        |
| ------------------------------- | ------ | --------------------------------- |
| Customer id is not blank or null       | silver | Row goes to rejects with a reason |
| Price matches the number format | silver | Row goes to rejects with a reason |
| invoice date is malformed | silver | row goes to rejects with a reason |
| malformed quantity | silver | row goes to rejects with a reason |
| no customer id associated to invoice | gold | added customer with id -1 and country Unknown |
| deduplication of unit prices | silver | followed the decision table in model.md |
| duplication of exact invoice lines  | silver | exact duplicate order lines removed |
| the fact row count must equal silver orders | gold | stop ingestion in gold |
| duplication of customers/products | silver | removed duplications |

Rules I would add
* no null keys in the fact 
* country "Unspecified" 
* a daily row-count threshold per delivery
* monitor percentage of exact duplicated invoice lines and raise an alert above a threshold
* flag invoices exports redundancies (previously already exported invoices)