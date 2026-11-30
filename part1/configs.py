kafka_config = {
   "bootstrap_servers": '127.0.0.1:9092',
   "security_protocol": 'PLAINTEXT',
   "topic_athletes_results": 'athlete_event_results'
}

mysql_config = {
   "jdbc_url": 'jdbc:mysql://172.23.240.1:3306/neo_data',
   "jdbc_table_athletes": 'neo_data.athlete_bio',
   "jdbc_table_results": 'neo_data.athlete_event_results',
   "username": 'spark_local',
   "password": 'spark'
}