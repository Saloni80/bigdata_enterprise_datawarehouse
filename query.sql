SELECT product_category, SUM(amount) AS total_sales
FROM main.default.clean_sales
GROUP BY product_category;