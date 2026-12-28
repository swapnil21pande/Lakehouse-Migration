from airflow import DAG
from airflow.models import Variable
from operators.gpn.gpn_wrapper import DatalakeScriptOperatorGPNWrapper,EmptyOperatorGPNWrapper,PythonOperatorGPNWrapper
from datetime import date, datetime, timedelta


default_args={
    # *** telemetry params start ***
    'telemetry_source': "{{ dag_run.conf.get('telemetry_source') }}",
    'cloud_provider': "{{ dag_run.conf.get('cloud_provider') }}",
    'correlation_id': "{{ dag_run.conf.get('correlation_id') }}",
    'trigger_type': "{{ dag_run.conf.get('trigger_type') }}",
    'group_id': "{{ dag_run.conf.get('group_id') }}",
    'group_version': "{{ dag_run.conf.get('group_version') }}",
    'etlbatchid': "{{ dag_run.conf.get('etlbatchid') }}",
    # *** telemetry params end ***
    'owner': 'airflow',
    'depends_on_past': False,
    'start_date': datetime(2025, 12, 11),
    'email': ['dlps@globalpayments.com'],
    'email_on_failure': True,
    'email_on_retry': False,
    'dataflow_default_options': {
    'project': Variable.get('project_id'),
    }
}

load_batch_id = str(datetime.utcnow().strftime("%Y%m%d%H%M%S%f")[:17])

with DAG('settlement_detail_ca_outgoing', schedule_interval=None, catchup=False, default_args=default_args,

         ) as dag:

    start_run=EmptyOperatorGPNWrapper(
        task_id='start_run'
    )


    create_outgoing_file = DatalakeScriptOperatorGPNWrapper(
        task_id='create_outgoing_file',
        audit_table='data_audit',
        mysql_conn_id='datalake_cloud_mysql',
        file_name='ubc_daily_transaction_fee-'+load_batch_id,
        xcom_push=True,
        pubsub_push=True,
        retries=3,
        bash_command="gcloud storage cat gs://{{ var.value.bucket_name }}/mas_fee/ca/scripts/ubc_daily_transaction_fee.sh > "
                     "{{ var.value.airflow_script_location }}/ubc_daily_transaction_fee.sh && "
                     "chmod 744 {{ var.value.airflow_script_location }}/ubc_daily_transaction_fee.sh && "
                     "bash {{ var.value.airflow_script_location }}/ubc_daily_transaction_fee.sh gs://{{ var.value.bucket_name }}/mas_fee/ca/outgoing gs://{{ var.value.lz_bucket_name }}/mas_fee/ca/outgoing",
        dag=dag,
    )

    create_outgoing_file_monthly = DatalakeScriptOperatorGPNWrapper(
        task_id='create_outgoing_file_monthly',
        audit_table='data_audit',
        mysql_conn_id='datalake_cloud_mysql',
        file_name='ubc_monthly_transaction_fee-'+load_batch_id,
        xcom_push=True,
        pubsub_push=True,
        retries=3,
        bash_command="gcloud storage cat gs://{{ var.value.bucket_name }}/mas_fee/ca/scripts/ubc_monthly_transaction_fee.sh > "
                     "{{ var.value.airflow_script_location }}/ubc_monthly_transaction_fee.sh && "
                     "chmod 744 {{ var.value.airflow_script_location }}/ubc_monthly_transaction_fee.sh && "
                     "bash {{ var.value.airflow_script_location }}/ubc_monthly_transaction_fee.sh gs://{{ var.value.bucket_name }}/mas_fee/ca/outgoing gs://{{ var.value.lz_bucket_name }}/mas_fee/ca/outgoing",
        dag=dag,
    )

start_run >> create_outgoing_file
start_run >> create_outgoing_file_monthly