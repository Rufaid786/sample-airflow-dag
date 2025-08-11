Why we are using Astro?

<brr>

It is specifically designed for airflow...Like AWS MWAA(Managed workflow for Apache airflow),the environment is already settled by Astro for the dags to run.Astro takes care of scaling, patching, upgrades and more.<br>


To get started follow this documentation https://www.astronomer.io/docs/astro/cli/get-started-cli<br>
>>Install astro :brew install astro<br>
>>astro dev init<br>
>>astro dev start<br>
>>After updating anything in the file you may need to restart .:astro dev restart<br>

why we need docker-compose.yml?<br>
Postgresql if we are running it in local,we need to run it in a container<br>


astro dev start —run the airflow packages in a container along with the container mentioned in docker compose<br>

<br>

Instead of postgresqldb ,we can also repoint it to cloud DBs.for eg:if you plan it to repoint it to AWS RDS,copy paste the endpoint of RDS and paste into host section in the aiflow UI for connecting it to the RDS DB
<br>

Apache airflow<br>

—Apache Airflow is an Open Source Platform build using python for managing and monitoring our workflows(one step after another)<br>
—It consists of DAGs(Directed Acyclic Graph) and each dag cosnsists of individual task units where each task do a certain operations(eg  for tasks:python operator(for performing certain operations through python code), bash operator((for performing certain operations through bash commands))