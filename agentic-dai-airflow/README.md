# Data source
Our platform is powered by an external source that stores data in the bucket (*digital-media-external-bq*) to which the external tables point.


The bucket has the structure <bucket>/<nometabella_raw>/<year>/<month>/<day>/<nometabella_raw>_<timestamp>.csv


Records with a null customer_id will be discarded during the transformation and cleaning process and will not be present in the silver level and above.


Records with an age out of range will be discarded during the transformation and cleaning process and will not be present in the silver level and above. Additionally, for each record in the customer_info with an invalid age, records will be inserted into the table *agentic-dai:utility.garbage_table* to track unvalidated and discarded records.


# AIRFLOW
The Airflow DAG is composed of the following tasks:

1. **silver_starting_status_task**: writes a record in *utility.status_table* indicating that the transformation task between the raw and silver layer has started.

2. **silver_task**: performs the transformations defined by the queries in data/data-model/silver/query.

3. **garbage_table_task**: updates *utility.garbage_table* by writing validation discards (e.g., customer age out of range).

4. **silver_completed_status_task**: updates the status table indicating that the silver layer transformations have been completed.

5. **gold_starting_status_task**: writes a record in *utility.status_table* indicating that the transformation task between the silver and gold layer has started.

6. **gold_task**: performs the transformations defined by the queries in *data/data-model/gold/query*

7. **gold_completed_status_task**: updates the status table indicating that the gold layer transformations have been completed.
