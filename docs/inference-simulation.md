# Simulación de la inferencia de viajes

`simulation/inference.mjs` compara, sin red, varias formas de asignar un viaje programado a cada autobús cuando se conoce la verdad.

**Los datos son sintéticos y los retrasos, supuestos. Los resultados comparan reglas entre sí; no miden la precisión con autobuses reales.** La simulación no consulta el origen, no usa muestras reales y no cambia el servicio: la publicación de inferencias sigue desactivada.

## Uso

```sh
node simulation/inference.mjs                       # 20 semillas, tabla
node simulation/inference.mjs --seeds 5 --only loop # solo los casos cuyo nombre contiene "loop"
node simulation/inference.mjs --from 101 --seeds 100 --json
```

La misma semilla da siempre el mismo resultado. `--json` escribe los recuentos de cada caso, que se pueden sumar entre ejecuciones con semillas distintas.

## Supuestos

- Línea recta con ida y vuelta, o circular con la primera parada repetida al final. 20 paradas cada 500 m y 2 minutos entre paradas.
- 6 horas de servicio y una ronda cada 75 segundos. En cada ronda se reciben la posición y las 4 próximas paradas de cada autobús, con ruido.
- Cada viaje sale con un retraso aleatorio: puntual (1 ± 2 minutos), medio (4 ± 4), fuerte (8 ± 6) o igual a la frecuencia (± 0,5). Un vehículo que llega tarde sale tarde en el viaje siguiente.
- Un 2 % de las rotaciones se cancela sin aviso, salvo que el caso indique otra cosa.
- Los vehículos siguen una rotación fija. En el caso de cambios, dos vehículos intercambian sus turnos sin aviso.

## Reglas

| Regla | Qué hace |
|---|---|
| `nearest` | Primer candidato de `associate`, sin margen |
| `current` | Código actual: `confirmed_in_shadow` |
| `guarded` | Margen actual, y no enlaza mientras un viaje anterior aún posible siga sin asignar |
| `tracked` | Sigue la identidad operativa: mínimo 5 rondas con candidato, y el 90 % de ellas con el mismo. Las rondas sin candidato no cuentan |
| `departure` | Salida observada de cabecera, asignada al último viaje que debía haber salido |
| `order` | El recorrido número n que aparece en el día es el viaje número n. Si varios del mismo sentido aparecen en la misma ronda, no los enlaza, porque no se sabe cuál salió antes |
| `anchored` | Referencia externa que dice qué viaje sale, válida solo para ese recorrido |
| `chained` | La misma referencia, extendida a los demás viajes del vehículo con su rotación |

**`anchored` y `chained` usan datos que la API no tiene hoy:** una referencia externa del viaje y la rotación de los vehículos. Además, suponen que se sabe qué vehículo corresponde a cada identidad operativa. Sus resultados ilustran solo este escenario, con rotación e identidad de vehículo conocidas. No son una cota general ni evidencia de precisión real. Por defecto, la mitad de los viajes tiene referencia.

## Resultados

20 semillas por caso. Cada celda indica **enlaces falsos entre los hechos (%) / cobertura (%)**. La cobertura es la parte de las recepciones que recibe un enlace, correcto o no; el resto son abstenciones.

**Los porcentajes cuentan recepciones, no viajes.** Una recepción es un autobús visto en una ronda:

- Las de un mismo viaje no son independientes: un viaje mal enlazado suma un fallo por cada ronda. Con `--json`, `journeysWrong` da los viajes con algún enlace falso.
- No se cuentan las recepciones perdidas ni los últimos tramos: la simulación deja de recibir cada autobús cuando pasa por la parada 17 de 20. La cobertura no mide, por tanto, la parte del servicio que se queda sin datos.

| Caso | `nearest` | `current` | `guarded` | `tracked` | `departure` | `order` | `anchored` | `chained` |
|---|---|---|---|---|---|---|---|---|
| 10 min, puntual | 2,9 / 99,4 | 0,1 / 76,6 | 0,0 / 33,6 | 1,2 / 81,5 | 11,3 / 99,5 | 30,6 / 100,0 | 0,0 / 49,4 | 0,0 / 81,4 |
| 10 min, medio | 41,4 / 99,4 | 32,7 / 40,3 | 0,0 / 3,3 | 40,2 / 76,3 | 14,8 / 99,8 | 32,2 / 97,3 | 0,0 / 49,4 | 0,0 / 83,7 |
| 10 min, fuerte | 71,4 / 99,3 | 79,2 / 37,8 | 0,0 / 2,2 | 71,7 / 76,5 | 46,5 / 99,9 | 39,0 / 94,2 | 0,0 / 49,4 | 0,0 / 84,3 |
| 15 min, puntual | 0,0 / 99,4 | 0,0 / 86,8 | 0,0 / 87,9 | 0,0 / 84,2 | 12,2 / 99,7 | 12,6 / 100,0 | 0,0 / 50,2 | 0,0 / 79,7 |
| 15 min, medio | 18,3 / 99,3 | 3,5 / 48,0 | 0,0 / 40,3 | 15,9 / 78,5 | 5,9 / 99,9 | 12,8 / 100,0 | 0,0 / 50,2 | 0,0 / 83,6 |
| 15 min, fuerte | 53,8 / 99,1 | 56,7 / 34,5 | 12,3 / 17,8 | 54,1 / 78,4 | 15,5 / 100,0 | 16,0 / 97,9 | 0,0 / 50,2 | 0,0 / 84,7 |
| 30 min, puntual | 0,0 / 99,4 | 0,0 / 86,7 | 0,0 / 97,9 | 0,0 / 84,2 | 12,7 / 98,5 | 14,5 / 100,0 | 0,0 / 53,1 | 0,0 / 81,2 |
| 30 min, medio | 0,5 / 99,4 | 0,0 / 50,2 | 0,0 / 96,7 | 0,2 / 84,0 | 4,6 / 99,6 | 14,6 / 100,0 | 0,0 / 53,0 | 0,0 / 84,8 |
| 30 min, fuerte | 10,7 / 99,3 | 0,8 / 22,7 | 4,2 / 82,2 | 9,2 / 81,2 | 1,7 / 99,8 | 14,5 / 100,0 | 0,0 / 53,0 | 0,0 / 84,8 |
| 60 min, puntual | 0,0 / 99,3 | 0,0 / 87,0 | 0,0 / 97,9 | 0,0 / 84,2 | 12,7 / 99,2 | 2,6 / 100,0 | 0,0 / 46,0 | 0,0 / 74,8 |
| 60 min, medio | 0,0 / 99,4 | 0,0 / 53,1 | 0,0 / 98,0 | 0,0 / 84,3 | 6,0 / 100,0 | 2,6 / 100,0 | 0,0 / 45,9 | 0,0 / 79,6 |
| 60 min, fuerte | 0,0 / 97,9 | 0,0 / 23,9 | 0,0 / 96,5 | 0,0 / 83,2 | 1,7 / 100,0 | 2,6 / 100,0 | 0,0 / 46,1 | 0,0 / 81,0 |
| 10 min, sin cancelaciones | 41,3 / 99,4 | 30,9 / 41,1 | 0,0 / 3,2 | 39,9 / 75,5 | 15,3 / 99,8 | 3,4 / 97,6 | 0,0 / 47,6 | 0,0 / 81,9 |
| 10 min, 10 % cancelados | 41,1 / 99,3 | 32,5 / 41,4 | 0,0 / 2,5 | 39,9 / 76,8 | 14,8 / 99,8 | 77,9 / 96,8 | 0,0 / 49,3 | 0,0 / 82,0 |
| 10 min, 40 % de recepciones perdidas | 41,5 / 99,4 | 33,9 / 26,0 | 0,0 / 2,8 | 40,6 / 66,6 | 14,8 / 60,7 | 32,7 / 96,9 | 0,0 / 49,3 | 0,0 / 84,3 |
| 10 min, bucle | 41,4 / 99,5 | 28,4 / 39,5 | 0,0 / 2,5 | 40,2 / 75,6 | 11,6 / 100,0 | 40,5 / 97,7 | 0,0 / 51,5 | 0,0 / 86,9 |
| 10 min, retraso igual a la frecuencia | 97,2 / 99,4 | 100,0 / 85,4 | 0,0 / 1,4 | 97,2 / 84,3 | 88,7 / 100,0 | 0,0 / 100,0 | 0,0 / 47,6 | 0,0 / 84,1 |
| 10 min, referencia en el 10 % | 41,4 / 99,4 | 32,7 / 40,3 | 0,0 / 3,3 | 40,2 / 76,3 | 14,8 / 99,8 | 32,2 / 97,3 | 0,0 / 9,7 | 0,0 / 31,1 |
| 10 min, referencia en el 100 % | 41,4 / 99,4 | 32,7 / 40,3 | 0,0 / 3,3 | 40,2 / 76,3 | 14,8 / 99,8 | 32,2 / 97,3 | 0,0 / 100,0 | 0,0 / 100,0 |
| 10 min, 5 % de referencias erróneas | 41,4 / 99,4 | 32,7 / 40,3 | 0,0 / 3,3 | 40,2 / 76,3 | 14,8 / 99,8 | 32,2 / 97,3 | 5,9 / 49,4 | 3,7 / 81,2 |
| 10 min, 5 % de cambios de vehículo | 41,9 / 99,4 | 33,6 / 40,2 | 0,0 / 3,3 | 40,7 / 76,4 | 14,9 / 99,8 | 32,2 / 97,4 | 0,0 / 49,4 | 1,3 / 81,7 |
| 30 min, sin cancelaciones | 0,7 / 99,5 | 0,0 / 50,1 | 0,0 / 96,3 | 0,2 / 83,8 | 4,9 / 99,6 | 0,0 / 100,0 | 0,0 / 52,4 | 0,0 / 86,7 |
| 30 min, 10 % cancelados | 0,3 / 99,4 | 0,0 / 48,3 | 0,0 / 96,6 | 0,0 / 83,8 | 3,3 / 99,8 | 42,2 / 100,0 | 0,0 / 52,8 | 0,0 / 86,5 |
| 30 min, 40 % de recepciones perdidas | 0,4 / 99,4 | 0,0 / 29,0 | 0,0 / 97,0 | 0,2 / 73,3 | 4,6 / 61,1 | 14,5 / 100,0 | 0,0 / 53,0 | 0,0 / 85,2 |
| 30 min, bucle | 0,5 / 99,1 | 0,0 / 42,7 | 0,0 / 96,7 | 0,0 / 83,5 | 0,0 / 100,0 | 1,3 / 100,0 | 0,0 / 46,9 | 0,0 / 86,8 |
| 30 min, retraso igual a la frecuencia | 100,0 / 91,2 | 100,0 / 82,6 | 100,0 / 89,8 | 100,0 / 77,2 | 82,3 / 100,0 | 0,0 / 100,0 | 0,0 / 52,4 | 0,0 / 52,4 |
| 30 min, referencia en el 10 % | 0,5 / 99,4 | 0,0 / 50,2 | 0,0 / 96,7 | 0,2 / 84,0 | 4,6 / 99,6 | 14,6 / 100,0 | 0,0 / 11,8 | 0,0 / 31,9 |
| 30 min, referencia en el 100 % | 0,5 / 99,4 | 0,0 / 50,2 | 0,0 / 96,7 | 0,2 / 84,0 | 4,6 / 99,6 | 14,6 / 100,0 | 0,0 / 100,0 | 0,0 / 100,0 |
| 30 min, 5 % de referencias erróneas | 0,5 / 99,4 | 0,0 / 50,2 | 0,0 / 96,7 | 0,2 / 84,0 | 4,6 / 99,6 | 14,6 / 100,0 | 2,8 / 53,0 | 1,8 / 84,2 |
| 30 min, 5 % de cambios de vehículo | 0,5 / 99,4 | 0,0 / 49,9 | 0,0 / 96,7 | 0,2 / 84,0 | 4,6 / 99,6 | 14,6 / 100,0 | 0,0 / 53,0 | 0,0 / 80,5 |

## Conclusiones

- **Seguir todo el recorrido no resuelve la ambigüedad.** `tracked` falla casi tanto como `nearest`: un retraso constante encaja igual de bien en todas las rondas.
- **Con un retraso igual a la frecuencia, todos los viajes que confirma el código actual son erróneos**, tanto con un autobús cada 10 minutos como cada 30.
- **La hora de salida no identifica el viaje por sí sola**, porque tiene la misma ambigüedad que el resto de horas.
- **Contar salidas funciona solo si no hay cancelaciones.** Una sola sin aviso desplaza todos los viajes siguientes. Con mucha frecuencia también falla si un autobús adelanta a otro.
- **Una referencia externa correcta sí resuelve el caso difícil.** En este escenario, con la rotación y el vehículo conocidos, una referencia en el 10 % de los viajes da alrededor de un 31 % de cobertura; en la mitad, entre el 75 % y el 87 % en la mayoría de los casos.
- **La calidad de la referencia limita el resultado.** Una errónea se propaga por la rotación, y los cambios de vehículo sin aviso también crean enlaces falsos.
- **Las cancelaciones, el bucle y las recepciones perdidas** apenas cambian los errores de `current`, pero perder recepciones reduce su cobertura.

## Sin simular

Varias variantes de una misma línea, geometría incompleta, medianoche, cambio de hora, recepciones repetidas, refuerzos, viajes parciales y retrasos medidos en la realidad.
