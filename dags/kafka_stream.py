import json
import logging
import time
from datetime import datetime

from airflow import DAG 
from airflow.operators.python import PythonOperator #this operator allows us to execute Python functions in our DAG


default_args = {
    'owner': 'airflow',
    'start_date': datetime(2026,3,24, 14,00) #start date for the DAG
}

API_URL = 'https://randomuser.me/api/'
API_TIMEOUT_SECONDS = 10
KAFKA_BOOTSTRAP_SERVERS = 'broker:29092'
KAFKA_TOPIC = 'user_data'
STREAM_DURATION_SECONDS = 60
# Pause after a failed fetch/send so an API or broker outage doesn't turn the
# streaming window into a tight retry loop that floods the API and the logs.
ERROR_BACKOFF_SECONDS = 1


def get_data():
    """Fetch one random user from the API.

    Uses a request timeout so a stalled connection cannot block the task past
    its 60-second streaming window, and raises on HTTP errors or an empty
    payload so stream_data logs and skips the record instead of crashing
    later with a KeyError/IndexError.
    """
    import requests

    response = requests.get(API_URL, timeout=API_TIMEOUT_SECONDS)
    response.raise_for_status()
    results = response.json().get('results') or []
    if not results:
        raise ValueError('randomuser API returned no results')

    return results[0]

def format_data(res):
    data={}
    data['first_name'] = res['name']['first']
    data['last_name'] = res['name']['last']
    data['gender'] = res['gender']
    data['address'] = (
        res['location']['street']['name']
        + ' ' + str(res['location']['street']['number'])
        + ' ' + res['location']['city']
        + ' ' + res['location']['state']
        + ' ' + res['location']['country']
    )
    data['postcode'] = str(res['location']['postcode'])
    data['email'] = res['email']
    data['username'] = res['login']['username'] 
    data['dob'] = res['dob']['date']
    data['registered_date'] = res['registered']['date']
    data['phone'] = res['phone']
    data['picture'] = res['picture']['medium']
    
    return data 
    


def stream_data():
    """Stream formatted random users to Kafka for STREAM_DURATION_SECONDS.

    A failed fetch or send is logged and skipped, followed by a short
    backoff, so one bad record doesn't end the run and an outage doesn't
    cause a burst of immediate retries.
    """
    from kafka import KafkaProducer

    producer = KafkaProducer(bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS, max_block_ms=5000)
    deadline = time.time() + STREAM_DURATION_SECONDS

    while time.time() <= deadline:
        try:
            res = format_data(get_data())
            producer.send(KAFKA_TOPIC, json.dumps(res).encode('utf-8'))
        except Exception as e:
            logging.error(f"Error sending message to Kafka: {e}")
            time.sleep(ERROR_BACKOFF_SECONDS)

    try:
        producer.flush()
    except Exception as e:
        logging.error(f"Error flushing Kafka producer: {e}")


with DAG('user_automation',
        default_args=default_args, #default arguments for the DAG
        schedule='@daily',
        catchup=False) as dag:

    streaming_task = PythonOperator(
        task_id='stream_data_from_api',
        python_callable=stream_data  #function that will stream data from API
    )
