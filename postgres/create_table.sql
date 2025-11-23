DROP TABLE IF EXISTS inventory;
DROP TABLE IF EXISTS inventory_temp;

CREATE TABLE inventory (
    sku VARCHAR(100) PRIMARY KEY,
    quantity INTEGER,
    "reorderPoint" INTEGER,
    "lastKey" TEXT,
    "lastEvent" VARCHAR(50),
    "lastOffset" BIGINT,
    "lastUpdated" TIMESTAMP
);
