import logging
from airflow.operators.bash import BashOperator

logger = logging.getLogger(__name__)

SODA_PATH = "/opt/airflow/include/soda"
DATASOURCE = "bq_datasource"


def yt_elt_data_quality(schema, check_name=None, trigger_rule="all_success"):
    checks_file = check_name or schema
    try:
        task = BashOperator(
            task_id=f"soda_test_{checks_file}",
            bash_command=(
                f"soda scan -d {DATASOURCE} -c {SODA_PATH}/configuration.yml "
                f"-v SCHEMA={schema} {SODA_PATH}/{checks_file}_checks.yml"
            ),
            trigger_rule=trigger_rule,
        )
        return task

    except Exception as e:
        logger.error(f"Error running data quality checks for schema '{schema}': {e}")
        raise e
