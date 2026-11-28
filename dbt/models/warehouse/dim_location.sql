{{ generate_dimension(
    source_model='stg_sensor_readings',
    source_column='SITE',
    key_column='LOCATION_ID',
    value_column='LOCATION'
) }}
