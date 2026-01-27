# FIRST HOMEWORK HSE_ETL
## Запуск dag-a
1) Запускаем контейнер
```bash
docker compose up -d
```
2) Находим в UI flatten_sources_to_linear
3) Нажимаем кнопку Trigger
## Репа
1) Трансформации:
  * [json](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/transformations/json_transform.py)
  * [xml](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/transformations/xml_transform.py)
2) [Даг](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/dags/flat_dag.py)
3) Источники
  * [json](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/sources/animals.json)
  * [xml](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/sources/nutrition.xml)
## Результаты
1) Airflow:
![airflow](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/result_airflow.png)    
2) Результат для json:    
![json](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/result_json.png)    
3) Результат для xml:    
![xml](https://github.com/ThisisFinee/HSE_DE_ETL_FIRST_HOMEWORK/blob/30b28dd9fd808070ea86c34321da720d2eb6badf/result_xml.png)
