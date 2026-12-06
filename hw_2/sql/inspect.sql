SELECT batch_id, page_number, jsonb_array_length(payload->'items') AS records
FROM raw.image_batches ORDER BY 1, 2;

SELECT image_id, rating, artist_name, tags, dominant_color_hex
FROM stg.images_clean ORDER BY image_id LIMIT 5;

SELECT count(*) AS images, count(DISTINCT image_id) AS unique_images
FROM ods.images;

SELECT image_id, artist_name, tags, valid_from, valid_to, is_current
FROM ods.image_history WHERE image_id IN (29813, 253)
ORDER BY image_id, valid_from;

SELECT batch_id, request_params, status, row_count, error FROM etl.batches ORDER BY observed_at;
SELECT run_id, batch_id, metrics FROM etl.batch_attempts ORDER BY finished_at;
