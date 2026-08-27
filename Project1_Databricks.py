
# BRONZE LAYER


bronze_customers = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/home/username/data/customers.csv")
)

(
    bronze_customers.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("bronze.customers")
)


bronze_products = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/mnt/data/products.csv")
)

(
    bronze_products.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("bronze.products")
)


bronze_orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/mnt/data/orders.csv")
)

(
    bronze_orders.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("bronze.orders")
)


bronze_order_items = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .csv("/mnt/data/order_items.csv")
)

(
    bronze_order_items.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("bronze.order_items")
)

# SILVER LAYER

silver_customers = (
    spark.table("bronze.customers")
    .dropna(how="all")
    .withColumn(
        "customer_id",
        F.trim(F.col("customer_id"))
    )
    .withColumn(
        "customer_name",
        F.trim(F.col("customer_name"))
    )
    .withColumn(
        "city",
        F.trim(F.col("city"))
    )
    .withColumn(
        "state",
        F.trim(F.col("state"))
    )
    .withColumn(
        "country",
        F.trim(F.col("country"))
    )
    .withColumn(
        "age",
        F.col("age").cast("int")
    )
    .withColumn(
        "signup_date",
        F.to_date("signup_date")
    )
    .filter(
        F.col("customer_id").isNotNull()
    )
    .dropDuplicates(["customer_id"])
)

(
    silver_customers.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.customers")
)


silver_products = (
    spark.table("bronze.products")
    .dropna(how="all")
    .withColumn(
        "product_id",
        F.trim(F.col("product_id"))
    )
    .withColumn(
        "product_name",
        F.trim(F.col("product_name"))
    )
    .withColumn(
        "category",
        F.trim(F.col("category"))
    )
    .withColumn(
        "price",
        F.col("price").cast("double")
    )
    .filter(
        F.col("product_id").isNotNull()
    )
    .filter(
        F.col("price") >= 0
    )
    .dropDuplicates(["product_id"])
)

(
    silver_products.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.products")
)


silver_orders = (
    spark.table("bronze.orders")
    .dropna(how="all")
    .withColumn(
        "order_id",
        F.trim(F.col("order_id"))
    )
    .withColumn(
        "customer_id",
        F.trim(F.col("customer_id"))
    )
    .withColumn(
        "order_date",
        F.to_date("order_date")
    )
    .withColumn(
        "order_status",
        F.upper(
            F.trim(F.col("order_status"))
        )
    )
    .filter(
        F.col("order_id").isNotNull()
    )
    .filter(
        F.col("customer_id").isNotNull()
    )
    .dropDuplicates(["order_id"])
)

(
    silver_orders.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.orders")
)


silver_order_items = (
    spark.table("bronze.order_items")
    .dropna(how="all")
    .withColumn(
        "order_id",
        F.trim(F.col("order_id"))
    )
    .withColumn(
        "product_id",
        F.trim(F.col("product_id"))
    )
    .withColumn(
        "quantity",
        F.col("quantity").cast("int")
    )
    .withColumn(
        "unit_price",
        F.col("unit_price").cast("double")
    )
    .filter(
        F.col("order_id").isNotNull()
    )
    .filter(
        F.col("product_id").isNotNull()
    )
    .filter(
        F.col("quantity") > 0
    )
    .filter(
        F.col("unit_price") >= 0
    )
    .withColumn(
        "revenue",
        F.col("quantity") * F.col("unit_price")
    )
)

(
    silver_order_items.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("silver.order_items")
)

# GOLD LAYER

silver_customers = spark.table("silver.customers")
silver_products = spark.table("silver.products")
silver_orders = spark.table("silver.orders")
silver_order_items = spark.table("silver.order_items")


dim_customer = (
    silver_customers
    .select(
        "customer_id",
        "customer_name",
        "age",
        "city",
        "state",
        "country",
        "signup_date"
    )
    .dropDuplicates(["customer_id"])
)

customer_window = Window.orderBy("customer_id")

dim_customer = (
    dim_customer
    .withColumn(
        "customer_key",
        F.row_number().over(customer_window)
    )
    .select(
        "customer_key",
        "customer_id",
        "customer_name",
        "age",
        "city",
        "state",
        "country",
        "signup_date"
    )
)

(
    dim_customer.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.dim_customer")
)


dim_product = (
    silver_products
    .select(
        "product_id",
        "product_name",
        "category",
        "price"
    )
    .dropDuplicates(["product_id"])
)

product_window = Window.orderBy("product_id")

dim_product = (
    dim_product
    .withColumn(
        "product_key",
        F.row_number().over(product_window)
    )
    .select(
        "product_key",
        "product_id",
        "product_name",
        "category",
        "price"
    )
)

(
    dim_product.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.dim_product")
)


date_range = (
    silver_orders
    .select("order_date")
    .agg(
        F.min("order_date").alias("min_date"),
        F.max("order_date").alias("max_date")
    )
    .collect()[0]
)

min_date = date_range["min_date"]
max_date = date_range["max_date"]

dim_date = spark.sql(
    f"""
    SELECT explode(
        sequence(
            to_date('{min_date}'),
            to_date('{max_date}'),
            interval 1 day
        )
    ) AS full_date
    """
)

dim_date = (
    dim_date
    .withColumn(
        "date_key",
        F.date_format(
            "full_date",
            "yyyyMMdd"
        ).cast("int")
    )
    .withColumn(
        "day",
        F.dayofmonth("full_date")
    )
    .withColumn(
        "month",
        F.month("full_date")
    )
    .withColumn(
        "month_name",
        F.date_format(
            "full_date",
            "MMMM"
        )
    )
    .withColumn(
        "quarter",
        F.quarter("full_date")
    )
    .withColumn(
        "year",
        F.year("full_date")
    )
    .withColumn(
        "day_of_week",
        F.date_format(
            "full_date",
            "EEEE"
        )
    )
    .withColumn(
        "is_weekend",
        F.when(
            F.dayofweek("full_date").isin(1, 7),
            1
        ).otherwise(0)
    )
)

(
    dim_date.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.dim_date")
)


fact_order = silver_orders

fact_order = (
    fact_order
    .join(
        dim_customer.select(
            "customer_id",
            "customer_key"
        ),
        on="customer_id",
        how="left"
    )
)

fact_order = (
    fact_order
    .join(
        dim_date.select(
            "full_date",
            "date_key"
        ),
        fact_order.order_date == dim_date.full_date,
        how="left"
    )
    .drop("full_date")
)

order_window = Window.orderBy("order_id")

fact_order = (
    fact_order
    .withColumn(
        "order_key",
        F.row_number().over(order_window)
    )
)

fact_order = fact_order.select(
    "order_key",
    "order_id",
    "customer_key",
    "date_key",
    "order_date",
    "order_status"
)

(
    fact_order.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.fact_order")
)


fact_order_item = silver_order_items

fact_order_item = (
    fact_order_item
    .join(
        fact_order.select(
            "order_id",
            "order_key",
            "customer_key",
            "date_key"
        ),
        on="order_id",
        how="left"
    )
)

fact_order_item = (
    fact_order_item
    .join(
        dim_product.select(
            "product_id",
            "product_key"
        ),
        on="product_id",
        how="left"
    )
)

order_item_window = Window.orderBy(
    "order_id",
    "product_id"
)

fact_order_item = (
    fact_order_item
    .withColumn(
        "order_item_key",
        F.row_number().over(
            order_item_window
        )
    )
)

fact_order_item = fact_order_item.select(
    "order_item_key",
    "order_key",
    "product_key",
    "customer_key",
    "date_key",
    "order_id",
    "product_id",
    "quantity",
    "unit_price",
    "revenue"
)

(
    fact_order_item.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable("gold.fact_order_item")
)


completed_orders = (
    fact_order
    .filter(
        F.col("order_status") == "COMPLETED"
    )
)


customer_revenue = (
    fact_order_item
    .join(
        completed_orders.select(
            "order_key"
        ),
        on="order_key",
        how="inner"
    )
    .groupBy(
        "customer_key"
    )
    .agg(
        F.sum(
            "revenue"
        ).alias(
            "total_revenue"
        ),
        F.countDistinct(
            "order_key"
        ).alias(
            "total_orders"
        )
    )
)


customer_metrics = (
    customer_revenue
    .withColumn(
        "average_order_value",
        F.col("total_revenue") /
        F.col("total_orders")
    )
    .withColumn(
        "customer_lifetime_value",
        F.col("total_revenue")
    )
    .withColumn(
        "repeat_customer_flag",
        F.when(
            F.col("total_orders") > 1,
            1
        ).otherwise(0)
    )
)

customer_metrics = (
    customer_metrics
    .join(
        dim_customer.select(
            "customer_key",
            "customer_id",
            "customer_name",
            "city",
            "state",
            "country"
        ),
        on="customer_key",
        how="left"
    )
)

(
    customer_metrics.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "gold.customer_metrics"
    )
)


revenue_metrics = (
    fact_order_item
    .join(
        completed_orders.select(
            "order_key"
        ),
        on="order_key",
        how="inner"
    )
    .groupBy(
        "date_key"
    )
    .agg(
        F.sum(
            "revenue"
        ).alias(
            "total_revenue"
        ),
        F.countDistinct(
            "order_key"
        ).alias(
            "total_orders"
        ),
        F.sum(
            "quantity"
        ).alias(
            "units_sold"
        )
    )
    .withColumn(
        "average_order_value",
        F.col("total_revenue") /
        F.col("total_orders")
    )
)

(
    revenue_metrics.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "gold.revenue_metrics"
    )
)


repeat_purchase_rate = (
    customer_metrics
    .agg(
        F.count("*").alias(
            "total_customers"
        ),
        F.sum(
            "repeat_customer_flag"
        ).alias(
            "repeat_customers"
        )
    )
    .withColumn(
        "repeat_purchase_rate",
        F.col("repeat_customers") /
        F.col("total_customers")
    )
)

(
    repeat_purchase_rate.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "gold.repeat_purchase_rate"
    )
)


product_performance = (
    fact_order_item
    .join(
        completed_orders.select(
            "order_key"
        ),
        on="order_key",
        how="inner"
    )
    .groupBy(
        "product_key"
    )
    .agg(
        F.sum(
            "quantity"
        ).alias(
            "units_sold"
        ),
        F.sum(
            "revenue"
        ).alias(
            "total_revenue"
        ),
        F.countDistinct(
            "order_key"
        ).alias(
            "total_orders"
        )
    )
)

product_performance = (
    product_performance
    .join(
        dim_product.select(
            "product_key",
            "product_id",
            "product_name",
            "category"
        ),
        on="product_key",
        how="left"
    )
)

(
    product_performance.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(
        "gold.product_performance"
    )
)