WITH lowest_sku AS (
    SELECT sku FROM inventory
    ORDER BY quantity ASC
    LIMIT 1
)
UPDATE inventory SET quantity = 0 WHERE sku IN (SELECT sku FROM lowest_sku);

SELECT sku, quantity FROM inventory WHERE quantity = 0;