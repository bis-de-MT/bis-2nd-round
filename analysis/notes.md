## Notes from notebook

### Customers

- daily dump of customers
- 9 null customers
- 8 duplicated customer IDs. Totally 16 duplications (2 each)
- significant UK skew (90% of shares)
- customer ID: int, country: str

### Products

* no row duplications
* 644 with 2 or more descriptions. No null ones
* 17% null or empty descriptions
* data mixes stock codes with other quantities life fees and adjustments
  * stock code length from 1 to 12
  * duplicated stock code variants differing by the case. In many such examples, you have a pair of valid description vs null description. A first approach would be to take the valid description variant
* 10 instances of stock codes having 0 unit prices. Not any instance having null unit prices. Probably those cases have to be filtered out by unclear now
* as far as I can tell the unit price column does not contain rows that are not a price
* so to wrap up biggest 2 issues I see are:
  * what unit price? I would exercise caution and ask the client. I'll assume I can take the price of the non null description
  * why are the dumping different quantities in the same file. Either faulty data contract or issues in their exports. Regardless of what need clarification. I'll split those quantities later on in the data model

### Orders

* no null invoices
* 3 types of invoices: normal, cancelled (starting with C), and invoices starting with A with StockCode B and Customer null. For cancelled invoices, quantity is always negative. There are however 1336 instances of negative quantities even tho prefix isnt C.
* Open question: InvoiceNo, StockCode, CustomerID would have appeared to be a composite key. However there are examples where we have duplications on this key (e.g. `555524|22698|16923`). Given that we have the quantity, why is this happening? Is it a duplication at export level or for some reason it can happen that multiple items bought in the same invoice are not collapsed into one row and increase the quantity?
* we have 5429 duplicated invoice lines
* important to standardise the case of StockCode between orders and products.
* Invoice date:
  * 2 examples of potentially malformed rows (`15/5/2011 14:48` and `1/11/2011 12:90|`)
  * max_date -->
    2011-12-09 12:50:00
  * min date --> 2010-12-01 08:26:00
  * question is why we have 1 year worth of spread in an hourly ingestion. Is this delta or backfill?
