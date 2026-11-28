{{ generate_dimension(
    source_model='stg_sensor_readings',
    source_column='ROOM_TYPE',
    key_column='ROOM_ID',
    value_column='ROOM'
) }}
