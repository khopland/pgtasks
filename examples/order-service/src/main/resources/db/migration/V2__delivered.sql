-- When the carrier's tracking feed said the parcel arrived (DeliveryTasks).
ALTER TABLE orders ADD COLUMN delivered_at timestamptz;
