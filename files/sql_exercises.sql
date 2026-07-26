-- In all exercises involving total sales or total revenue, only "Paid" orders are included. "Pending" and "Failed" orders are excluded, and refunded amounts are deducted from the totals.


-- Q1. Intermediate SQL Queries
-- 1. Find top 10 customers by revenue.
SELECT
	customer_id,
	(sum(CASE WHEN payment_status = "Paid" THEN quantity*unit_price ELSE 0 END)) - (sum(CASE WHEN payment_status = "Refunded" THEN quantity*unit_price ELSE 0 END)) AS total_amount
FROM orders
GROUP BY customer_id
ORDER BY total_amount DESC
LIMIT 10
;

-- 2. Find month-over-month sales growth.

WITH total_amount AS(
SELECT
	strftime('%Y%m',date(order_date)) AS year_month,
	(sum(CASE WHEN payment_status = "Paid" THEN quantity*unit_price ELSE 0 END)) - (sum(CASE WHEN payment_status = "Refunded" THEN quantity*unit_price ELSE 0 END)) AS total_amount
FROM orders
GROUP BY year_month
),

total_amount_lag AS(
SELECT
	year_month,
	total_amount,
	LAG (total_amount,1) OVER (
		ORDER BY year_month ASC
		) AS previous_total_amount
FROM total_amount
)

SELECT
	year_month,
	total_amount,
	previous_total_amount,
	total_amount - previous_total_amount AS sales_growth
FROM total_amount_lag
;

-- 3. Find customers who ordered in consecutive months.
WITH buyer_customer_month AS (
SELECT DISTINCT
	customer_id,
	strftime('%Y%m',date(order_date)) AS year_month,
	CAST(strftime('%Y', order_date) AS INTEGER) * 12 + CAST(strftime('%m', order_date) AS INTEGER) AS month_number
FROM orders
),

lag_customers AS (
SELECT
	customer_id,
	year_month,
	month_number,
	LAG(month_number,1) OVER (
		PARTITION BY customer_id
        ORDER BY month_number ASC
    ) AS previous_month
	
FROM buyer_customer_month
)	
	
SELECT DISTINCT
	customer_id
FROM lag_customers
WHERE month_number-coalesce(previous_month,0) = 1
order by customer_id
;

-- 4. Find products never ordered.
SELECT
	p.product_id,
	p.product_name
FROM products p
LEFT JOIN orders o ON p.product_id=o.product_id
WHERE o.product_id IS NULL
;

-- 5. Find revenue contribution percentage by category.
WITH total_revenue AS (
SELECT
	(sum(CASE WHEN payment_status = "Paid" THEN quantity*unit_price ELSE 0 END)) - (sum(CASE WHEN payment_status = "Refunded" THEN quantity*unit_price ELSE 0 END)) AS total_revenue
FROM orders
),

total_revenue_per_product AS (
SELECT
	product_id,
	(sum(CASE WHEN payment_status = "Paid" THEN quantity*unit_price ELSE 0 END)) - (sum(CASE WHEN payment_status = "Refunded" THEN quantity*unit_price ELSE 0 END)) AS total_revenue
FROM orders
GROUP BY product_id
),

total_revenue_per_category AS (
SELECT
	p.category,
	SUM(o.total_revenue) AS total_revenue
FROM total_revenue_per_product o
LEFT JOIN products p ON o.product_id=p.product_id
GROUP BY p.category
)

SELECT
	p.category,
	p.total_revenue,
	t.total_revenue,
	round(p.total_revenue/t.total_revenue*100,2) as percentage_revenue
FROM total_revenue_per_category p, total_revenue t
;
		
-- Q2. Advanced SQL
-- 1. Rank customers based on total revenue.
WITH total_amount_customer AS(
SELECT
	customer_id,
	(sum(CASE WHEN payment_status = "Paid" THEN quantity*unit_price ELSE 0 END)) - (sum(CASE WHEN payment_status = "Refunded" THEN quantity*unit_price ELSE 0 END)) AS total_amount
FROM orders
GROUP BY customer_id
)
SELECT
	customer_id,
	total_amount,
	RANK() OVER (
		ORDER BY total_amount DESC
	) AS revenue_rank
FROM total_amount_customer
GROUP BY customer_id
;

-- 2. Find running total sales by month. 
WITH monthly_revenue AS(
SELECT
	strftime('%Y%m',date(order_date)) as year_month,
	(sum(CASE WHEN payment_status = "Paid" THEN quantity*unit_price ELSE 0 END)) - (sum(CASE WHEN payment_status = "Refunded" THEN quantity*unit_price ELSE 0 END)) AS amount
FROM orders
group by year_month
)

SELECT
	year_month,
	amount,
	sum(amount) OVER(ORDER BY year_month) running_amount
FROM monthly_revenue
ORDER BY year_month
;

-- 3. Find the highest selling product per category.
WITH product_quantity AS(
SELECT
	product_id,
	sum(case WHEN payment_status = "Paid"THEN quantity ELSE 0 END) as total_quantity
FROM orders
group by product_id
),

ranked_product_quantity_per_category AS(
SELECT
	p.category,
	pq.product_id,
	p.product_name,
	total_quantity,
	rank() OVER( PARTITION BY p.category ORDER BY total_quantity DESC) AS rank_quantity
FROM product_quantity pq
LEFT JOIN products p ON pq.product_id=p.product_id
)

SELECT
	category,
	product_id,
	product_name,
	total_quantity
FROM ranked_product_quantity_per_category
WHERE rank_quantity =1
;

-- 4. Find 7-day rolling average sales.
WITH RECURSIVE calendar AS(
SELECT MIN(date(order_date)) AS calendar_date
FROM orders

UNION ALL

SELECT date(calendar_date, '+1 day')
FROM calendar
WHERE calendar_date < (SELECT MAX(date(order_date))FROM orders)
),
daily_sales AS(
SELECT
	order_date,
	(sum(CASE WHEN payment_status = "Paid" THEN quantity*unit_price ELSE 0 END)) - (sum(CASE WHEN payment_status = "Refunded" THEN quantity*unit_price ELSE 0 END)) AS total_amount
FROM orders
GROUP BY order_date
)

SELECT
	c.calendar_date,
	ds.order_date,
	ds.total_amount,
	round(avg(coalesce(ds.total_amount,0)) OVER (
		ORDER BY c.calendar_date
        ROWS BETWEEN 6 PRECEDING AND CURRENT ROW
        ),2) as avg_7days_sales
FROM calendar c
LEFT JOIN daily_sales ds ON c.calendar_date=ds.order_date
ORDER BY c.calendar_date
;



