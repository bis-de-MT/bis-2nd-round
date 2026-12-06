from pyspark.sql import functions as F, DataFrame, Window
import logging
import os
from pyspark.sql.types import DecimalType
from .common import read_parquet

logger = logging.getLogger(__name__)

def top_10_countries_by_number_of_customers(spark) -> DataFrame:

    return spark.sql('''
        select country, count(distinct customer_id) as n_customers, round(count(customer_id)/(select count(customer_id) from dim_customer where customer_id!=-1)*100,2) as customers_pct from dim_customer
        where customer_id!=-1
        group by country
        order by count(*) desc
        limit 10
    ''')

def revenue_distribution_by_country(spark) -> DataFrame:

    return spark.sql('''
        select country, sum(line_amount) as revenue, round(sum(line_amount)* 100/(select sum(line_amount)  from fact_order_line where line_type='sale'), 2) as sales_volume_pct
        from fact_order_line
        join dim_customer using (customer_key)
        where line_type = 'sale'
        group by country
        order by sales_volume_pct desc
    ''')

def average_unit_price_vs_sales_volume(spark) -> DataFrame:
    #Relationship between average unit price of products and their sales volume.
    return spark.sql('''
    with sales as (select * from fact_order_line where line_type = 'sale')
        select corr(sale_volume, avg_unit_price) as correlation from (
            select stock_code, sum(quantity) as sale_volume, avg(sales.unit_price) as avg_unit_price
            from dim_product
            join sales using (product_key)
            where product_type = 'merchandise'
            group by stock_code
            order by sale_volume desc
        )
    ''')


def top_3_products_by_unit_price_drop_last_month(spark) -> DataFrame:
    '''
    Note: this one assumes we have daily full dump of products and 
    each day we save this snapshot with snapshot_date.
    So we're comparing current snapshot_date products version vs previous month one 
    '''

    return spark.sql('''
        with current_prices as (
            select stock_code, unit_price as current_unit_price, snapshot_date as latest_date
            from (
                select stock_code, unit_price, snapshot_date, row_number() over (partition by stock_code order by snapshot_date desc) as nrow
                from silver_products
            ) where nrow = 1
        )
        select current_prices.*, previous_prices.unit_price as previous_unit_price, case when previous_prices.unit_price != 0 then (current_unit_price-previous_prices.unit_price)*100/previous_prices.unit_price else 0 end as unit_price_drop
            from current_prices
            join silver_products as previous_prices using(stock_code)
            where previous_prices.snapshot_date = add_months(latest_date, -1) 
            and current_unit_price < previous_prices.unit_price    
            order by unit_price_drop
            limit 3

    ''')

def run_queries(spark, silver_folder: str, gold_folder: str):
    '''
    Run and show the result of the 4 queries
    '''

    fact_order_line = spark.read.parquet(os.path.join(gold_folder, 'fact_order_line.parquet'))
    dim_product = spark.read.parquet(os.path.join(gold_folder, 'dim_product.parquet'))
    dim_customer = spark.read.parquet(os.path.join(gold_folder, 'dim_customer.parquet'))
    silver_products = spark.read.parquet(os.path.join(silver_folder, 'products.parquet'))
    # register temp views
    fact_order_line.createOrReplaceTempView('fact_order_line')
    dim_product.createOrReplaceTempView('dim_product')
    dim_customer.createOrReplaceTempView('dim_customer')
    silver_products.createOrReplaceTempView('silver_products')

    logger.info('Top 10 countries by number of customers')
    top_10_countries_by_number_of_customers(spark).show()

    logger.info('Revenue distribution by country')
    revenue_distribution_by_country(spark).show(50, truncate=False)

    logger.info('Average unit price against sales volume')
    average_unit_price_vs_sales_volume(spark).show()

    logger.info('Top 3 price drops in the last month')
    top_3_products_by_unit_price_drop_last_month(spark).show()
