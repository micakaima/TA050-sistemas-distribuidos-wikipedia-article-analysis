# TP Sistemas Distribuidos I: Wikipedia Article Analysis

## Dataset

Para descargar los archivos de input para probar el sistema, se utiliza el siguiente comando.
```
python3 scripts/generate_same_inputs.py
```
Su archivo de configuración puede ser encontrado en `scripts/configs/generate_same_inputs_config.json`. Dentro de éste, se pueden configurar la *cantidad de clientes* para los cuales se quiere generar inputs, la *cantidad de archivos en inglés*, y la *cantidad de archivos en francés* a descargar.

Durante la realización de la demo, se utilizaron los valores: `num_clients=3`, `en_files_sample_amount=20`, `fr_files_sample_amount=20`, permitiendo un volumen de datos de 2,1GB para cada cliente, que se procesan en un tiempo de aproximadamente 20 minutos. 

Para pruebas con volúmenes más pequeños, se puede utilizar:
| Cantidad de Archivos  | Volumen por Cliente |
| ------------- | ------------- |
| `en=fr=2`     | 178MB     |
| `en=fr=4`      | 375MB     |
| `en=fr=8`      | 744MB     |

Otros scripts que se pueden utilizar para generar los archivos de input incluyen:
```
python3 scripts/generate_different_inputs.py 
python3 scripts/generate_short_input.py
```
La diferencia entre éstos radica en cómo se reparten los archivos y qué tan largo es el/los archivos de input generados. Por ejemplo, `generate_same_inputs.py` permite repartir los mismos N archivos en inglés y M archivos en francés a todos los clientes especificados, cada input con un peso idéntico; mientras que `generate_different_inputs.py` reparte todos archivos diferentes entre los clientes, aunque cada input con un peso distinto. Ambos fueron utilizados previamente para de probar el sistema, pero por simplicidad solemos utilizar `generate_same_inputs.py`.


## Solución Base

Para obtener una solución del sistema que luego pueda ser utilizada para comparar resultados con las ejecuciones de los escenarios, hay dos opciones.

### Opción 1
Para obtener una solución secuencial, se puede utilizar el siguiente script.
```
go run scripts/solve_sequencially.go
```
Este tiene un archivo de configuración en `scripts/configs/solve_sequencially_config.json`, donde se puede especificar de dónde obtiene los inputs, y dónde se almacenarán los resultados. Por defecto, deja los resultados en `data/expected_results`, si hay 2 clientes, generaría los directorios `data/expected_results/results_0` y `data/expected_results/results_1`.

### Opción 2

Otra forma de obtener una solución base es ejecutando el sistema sin provocar fallas con *Chaos Monkey*. Para ello, se ejecuta el comando `make up`. La configuración de escalabilidad (cantidad de nodos, etc.) se encuentra en `scripts/configs/update_docker_compose_config.json`, si se modifica este archivo, hace falta ejecutar el comando para realizar el update de docker-compose, este script se encuentra en `scripts/update_docker_compose.py`. La secuencia tras modificar la configuración sería:
```
python3 scripts/update_docker_compose.py
make up
```

Tras terminar la ejecución, se llama a `make down`. 

**Cuidado**: Los resultados de la ejecución, a diferencia de la solución secuencial, se guardan en `data/output`, creando 1 directorio por cliente. Si hay 2 clientes, se generarían los directorios `data/output/output_0` y `data/output/output_1`. 


## Escenarios

A continuación, presentamos los distintos escenarios preparados para demostrar el comportamiento del sistema ante fallas. Los escenarios están almacenados dentro de `demo`, cada uno con su propia configuración de escalabilidad (cantidad de nodos, etc.) para aislar los casos de prueba y lograr probar distintos valores de configuración sin salirnos del mismo escenario.

* Los escenarios toman los datos de input ubicados en `data/input`
* Los resultados de los escenarios se generan en `data/output`, creando un directorio por cliente.

**Cuidados**: Los resultados de cada escenario pisan lo que había en `data/output`, si había algo.

### 1. Random Kills / Bajas al Azar

**Descripción**: Un script *Chaos Monkey* provoca que se caigan nodos al azar del sistema, cada 10 segundos. Entre los nodos excluídos están los Clientes, Load Balancer, Gateways, RabbitMQ y al menos un Health Checker. La caída de nodos empieza tras 30 segundos después de ejecutar el comando para levantar los contenedores.

Para ejecutar el escenario se utiliza el siguiente comando.
```
python3 demo/random_kills_scenario/manual/run_scenario.py
```
* La configuración del *Chaos Monkey* se encuentra en `demo/random_kills_scenario/manual/chaos_monkey_config.json`. Se permite configurar los nodos exceptuados de las caídas, y el intervalo de tiempo entre caídas.
* La configuración de escalabilidad para el escenario (cantidad de nodos, etc.) se encuentra en `demo/random_kills_scenario/manual/docker_compose_config.json`. 

Durante la demo, se manejaron 3 clientes, y con un clúster de nodos Health Checker de 3 nodos.

### 2. Catastrophy / Catástrofe

**Descripción**: Se ejecuta el sistema durante cierto tiempo y luego se matan todos los nodos a excepción de los Clientes, Gateways, Load Balancer y uno de los Health Checker. El comando para la catástrofe se ejecuta 20 segundos después de ejecutar el comando para levantar los contenedores.

Para ejecutar el escenario se utiliza el siguiente comando.
```
python3 demo/catastrophy_scenario/run_scenario.py
```
* La configuración del script que mata a los nodos se encuentra en `demo/catastrophy_scenario/kill_containers_config.json`. Se permite configurar los nodos que se matarán.
* La configuración de escalabilidad para el escenario (cantidad de nodos, etc.) se encuentra en `demo/catastrophy_scenario/docker_compose_config.json`. 

### 3. Leader Election / Elección de Líder

**Descripción**: Sólo se ejecutan los contenedores del clúster de nodos Health Checker, en un entorno aislado. Se ejecuta el script de *Chaos Monkey*, el cual mata aleatoriamente cada 10 segundos a algún nodo Health Checker, permitiendo visualizar el proceso de elección de líder y detección de caídas entre peers. El *Chaos Monkey* se ejecuta 15 segundos después de comandar el levantamiento de contenedores.

Este escenario no devuelve ningún resultado, ya que sólo están los nodos Health Checker y es sólo para demostrar el comportamiento de elección de líder. Sin embargo, se puede verificar que esta elección no afecta al resultado en el escenario de Random Kills / Bajas al Azar, matando manualmente al Health Checker líder. Otra opción es configurar que no sólo estén los nodos Health Checker, en el archivo de configuración de escalabilidad.

Para ejecutar el escenario se utiliza el siguiente comando.
```
python3 demo/leader_election_scenario/run_scenario.py
```

* La configuración del *Chaos Monkey* se encuentra en `demo/leader_election_scenario/chaos_monkey_config.json`.
* La configuración de escalabilidad para el escenario se encuentra en `demo/leader_election_scenario/docker_compose_config.json`.

### 4. Caída de Clientes / Gateways

**Descripción**: Se ejecuta el sistema durante cierto tiempo y luego se mata un Cliente y/o Gateways, según lo especificado en el archivo de configuración. El comando para matar los contenedores se ejecuta después de 20 segundos de levantar los contenedores.

Debido a que el Cliente no es un nodo monitoreado por los Health Checkers del sistema, su resurrección debe ocurrir manualmente. Esta resurrección no está incluída dentro de la ejecución automática del escenario, sino que se debe llamar a `docker start` en otra terminal para resucitar el cliente.

Para ejecutar el escenario se utiliza el siguiente comando.
```
python3 demo/client_gateway_scenario/run_scenario.py
```

* La configuración del script que mata a los nodos se encuentra en `demo/client_gateway_scenario/kill_containers_config.json`. Por defecto se mata a un cliente, y a los dos gateway.
* La configuración de escalabilidad para el escenario se encuentra en `demo/client_gateway_scenario/docker_compose_config.json`.

### 5. Duplication / Duplicación de Mensajes

**Descripción**: En este escenario no se matan contenedores, sino que se inyectan duplicados artificialmente para demostrar idempotencia de los mensajes. Cada nodo, al publicar un mensaje, tiene una probabilidad configurable de publicarlo dos veces con la misma identidad y datos.

La inyección de duplicados se configura con la variable `duplicate_send_prob`. En la configuración default del escenario, está un valor del *0.2*.

Para ejecutar el escenario se utiliza el siguiente comando.
```
python3 demo/duplication_scenario/run_scenario.py
```

* La configuración de escalabilidad para el escenario se encuentra en `demo/duplication_scenario/docker_compose_config.json`.

## Comparación de Resultados

Para comparar los resultados entre una ejecución con fallas y una solución base, para un cliente `client_0`, se utiliza el siguiente comando.
```
python3 scripts/compare_all_outputs.py -c 0
```
Este script toma los directorios base especificados en el archivo de configuración ubicado en `scripts/configs/compare_all_outputs_config.json`, por defecto toma los directorios base de `data/expected_results` y `data/output`. Internamente, el script toma los directorios base y compara los resultados por cliente, es decir, dentro de los directorios base, buscaría comparar los directorios  `data/expected_results/results_0` y `data/output/output_0`. 

Para comparar los resultados de los demás clientes, cambiar el flag `-c 0` por `-c 1`, `-c 2`, etc.

**Cuidados**: Si se decide comparar una solución base que provenga de una ejecución sin fallas (la opción 2), tener en cuenta que ambas dejan los resultados en `data/output` y podrían pisarse si no se guardan los resultados de una en un directorio aparte. En tal caso, asegurarse de actualizar los directorios base del script comparador. Si se usa la solución secuencial (la opción 1), no hacen falta pasos adicionales, ya que se guardan en `data/expected_results`.

Otros scripts que se pueden utilizar para comparar resultados son:
* `scripts/compare_specific_outputs.py`: compara archivos específicos. Sirve para comparar los resultados de cada query individualmente. Se fija que existan las mismas líneas (no mira el orden) la misma cantidad de veces. **NO** sirve para comparar la query 2, que exige comparación de bytes.
* `scripts/compare_q2_deterministic.py`: se utiliza para comparar resultados de la query 2 en específico. Incluye comparación de bytes (siguiendo un margen de tolerancia) y errores.

El script `scripts/compare_all_outputs.py` internamente utiliza estos dos.


## Storage de Imágenes

Opcionalmente, se puede utilizar el siguiente comando para descargar de antemano las imágenes de la query 2 en un storage compartido por los nodos que hacen la descarga.
```
python3 scripts/seed_image_storage.py
```

Este script toma los archivos de input ubicados en `data/input` y descarga las imágenes llamando a la API, respetando los Retry-After que ésta pueda devolver. Las imágenes descargadas se encuentran en `data/storage/images`.

Durante la demo, se descargaron las imágenes pertenecientes a sólo 2 archivos de input parquet de inglés y 2 de francés (`en=fr=2`). Aunque el sistema también funciona bien sin ninguna imagen en el storage.

Existen variables de configuración que permiten al sistema dar la posibilidad de leer del storage (`storage_read`), y actualizarlo cuando se descarga correctamente una nueva imagen (`storage_write`). Para realizar las pruebas de tiempo y durante la demo, se configuró  `storage_write=false` así las ejecuciones son fair, teniendo en todas ellas las mismas imágenes dentro del storage.