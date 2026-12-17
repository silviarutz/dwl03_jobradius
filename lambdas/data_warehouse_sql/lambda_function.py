SELECT
    table_name,
    column_name,
    data_type
FROM information_schema.columns
WHERE table_schema = 'gold'
  AND table_name IN (
      'dim_canton',
      'dim_grossregion',
      'dim_date'
  )
ORDER BY table_name, ordinal_position;