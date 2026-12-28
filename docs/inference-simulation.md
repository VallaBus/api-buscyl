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

3.280 semillas por caso, de la 1001 a la 4280 (`--from 1001 --seeds 3280`, unas 18 horas de CPU). Cada celda indica **enlaces falsos entre los hechos (%) / cobertura (%)**. La cobertura es la parte de las recepciones que recibe un enlace, correcto o no; el resto son abstenciones. Un 0,0 puede ser un valor inferior al 0,05 %.

**Los porcentajes cuentan recepciones, no viajes.** Una recepción es un autobús visto en una ronda:

- Las de un mismo viaje no son independientes: un viaje mal enlazado suma un fallo por cada ronda. Con `--json`, `journeysWrong` da los viajes con algún enlace falso.
- No se cuentan las recepciones perdidas ni los últimos tramos: la simulación deja de recibir cada autobús cuando pasa por la parada 17 de 20. La cobertura no mide, por tanto, la parte del servicio que se queda sin datos.

| Caso | `nearest` | `current` | `guarded` | `tracked` | `departure` | `order` | `anchored` | `chained` |
|---|---|---|---|---|---|---|---|---|
| 10 min, puntual | 3,2 / 99,4 | 0,1 / 76,8 | 0,0 / 29,8 | 1,5 / 81,5 | 11,1 / 99,7 | 28,2 / 100,0 | 0,0 / 50,1 | 0,0 / 81,4 |
| 10 min, medio | 39,9 / 99,4 | 29,3 / 40,5 | 0,0 / 2,6 | 38,6 / 76,0 | 15,1 / 99,9 | 30,3 / 97,1 | 0,0 / 50,1 | 0,0 / 83,8 |
| 10 min, fuerte | 71,0 / 99,3 | 77,9 / 37,1 | 3,7 / 1,7 | 71,2 / 76,2 | 45,3 / 99,9 | 38,7 / 94,3 | 0,0 / 50,1 | 0,0 / 84,6 |
| 15 min, puntual | 0,1 / 99,4 | 0,0 / 86,1 | 0,0 / 83,2 | 0,0 / 84,1 | 10,9 / 99,5 | 20,1 / 100,0 | 0,0 / 50,0 | 0,0 / 80,9 |
| 15 min, medio | 19,1 / 99,4 | 4,6 / 48,1 | 0,0 / 40,6 | 16,8 / 78,6 | 5,6 / 99,8 | 20,2 / 99,8 | 0,0 / 50,0 | 0,0 / 83,3 |
| 15 min, fuerte | 53,9 / 99,3 | 58,3 / 34,7 | 13,0 / 18,1 | 53,9 / 78,3 | 16,9 / 99,9 | 22,9 / 98,1 | 0,0 / 50,0 | 0,0 / 84,1 |
| 30 min, puntual | 0,0 / 99,4 | 0,0 / 86,3 | 0,0 / 97,9 | 0,0 / 84,3 | 10,6 / 99,1 | 10,3 / 100,0 | 0,0 / 49,9 | 0,0 / 78,9 |
| 30 min, medio | 0,3 / 99,4 | 0,0 / 50,8 | 0,0 / 97,0 | 0,2 / 84,0 | 4,8 / 99,5 | 10,3 / 100,0 | 0,0 / 49,9 | 0,0 / 81,3 |
| 30 min, fuerte | 11,8 / 99,2 | 0,3 / 22,6 | 2,8 / 80,6 | 10,4 / 81,3 | 1,7 / 99,8 | 10,3 / 100,0 | 0,0 / 49,9 | 0,0 / 82,1 |
| 60 min, puntual | 0,0 / 99,4 | 0,0 / 86,3 | 0,0 / 97,9 | 0,0 / 84,2 | 9,6 / 98,1 | 5,0 / 100,0 | 0,0 / 50,5 | 0,0 / 79,1 |
| 60 min, medio | 0,0 / 99,4 | 0,0 / 50,8 | 0,0 / 97,9 | 0,0 / 84,2 | 4,4 / 99,1 | 5,0 / 100,0 | 0,0 / 50,5 | 0,0 / 81,4 |
| 60 min, fuerte | 0,0 / 97,0 | 0,0 / 23,6 | 0,0 / 95,5 | 0,0 / 82,4 | 1,6 / 99,7 | 5,0 / 100,0 | 0,0 / 50,5 | 0,0 / 82,3 |
| 10 min, sin cancelaciones | 40,0 / 99,4 | 29,2 / 40,1 | 0,0 / 2,7 | 38,7 / 76,0 | 15,0 / 99,9 | 3,4 / 97,1 | 0,0 / 50,0 | 0,0 / 84,1 |
| 10 min, 10 % cancelados | 40,0 / 99,4 | 30,2 / 42,1 | 0,0 / 2,5 | 38,6 / 75,9 | 15,0 / 99,9 | 73,4 / 97,4 | 0,0 / 50,0 | 0,0 / 83,0 |
| 10 min, 40 % de recepciones perdidas | 39,9 / 99,4 | 31,1 / 26,5 | 0,0 / 2,6 | 38,6 / 66,3 | 15,1 / 61,4 | 31,2 / 96,8 | 0,0 / 50,1 | 0,0 / 84,6 |
| 10 min, bucle | 39,7 / 99,4 | 28,9 / 40,6 | 0,0 / 2,8 | 38,4 / 76,1 | 11,3 / 100,0 | 31,0 / 97,2 | 0,0 / 50,1 | 0,0 / 86,1 |
| 10 min, retraso igual a la frecuencia | 97,2 / 99,4 | 100,0 / 85,6 | 0,0 / 1,4 | 97,2 / 84,2 | 89,2 / 100,0 | 0,0 / 100,0 | 0,0 / 50,0 | 0,0 / 86,2 |
| 10 min, referencia en el 10 % | 39,9 / 99,4 | 29,3 / 40,5 | 0,0 / 2,6 | 38,6 / 76,0 | 15,1 / 99,9 | 30,3 / 97,1 | 0,0 / 10,1 | 0,0 / 32,3 |
| 10 min, referencia en el 100 % | 39,9 / 99,4 | 29,3 / 40,5 | 0,0 / 2,6 | 38,6 / 76,0 | 15,1 / 99,9 | 30,3 / 97,1 | 0,0 / 100,0 | 0,0 / 100,0 |
| 10 min, 5 % de referencias erróneas | 39,9 / 99,4 | 29,3 / 40,5 | 0,0 / 2,6 | 38,6 / 76,0 | 15,1 / 99,9 | 30,3 / 97,1 | 5,0 / 50,1 | 3,3 / 82,3 |
| 10 min, 5 % de cambios de vehículo | 40,2 / 99,4 | 29,7 / 40,3 | 0,0 / 2,6 | 38,9 / 75,9 | 15,2 / 99,9 | 30,3 / 97,1 | 0,0 / 50,1 | 1,5 / 82,6 |
| 30 min, sin cancelaciones | 0,3 / 99,4 | 0,0 / 50,8 | 0,0 / 97,0 | 0,2 / 84,0 | 4,8 / 99,5 | 0,0 / 100,0 | 0,0 / 50,0 | 0,0 / 81,7 |
| 30 min, 10 % cancelados | 0,4 / 99,4 | 0,0 / 50,8 | 0,0 / 97,0 | 0,2 / 84,0 | 4,8 / 99,5 | 38,7 / 100,0 | 0,0 / 50,3 | 0,0 / 80,4 |
| 30 min, 40 % de recepciones perdidas | 0,4 / 99,4 | 0,0 / 30,4 | 0,0 / 97,0 | 0,2 / 73,6 | 4,8 / 61,3 | 10,3 / 100,0 | 0,0 / 49,9 | 0,0 / 82,0 |
| 30 min, bucle | 0,4 / 99,4 | 0,0 / 51,2 | 0,0 / 96,9 | 0,2 / 84,0 | 0,0 / 100,0 | 10,5 / 100,0 | 0,0 / 49,8 | 0,0 / 83,1 |
| 30 min, retraso igual a la frecuencia | 100,0 / 91,1 | 100,0 / 82,5 | 100,0 / 89,7 | 100,0 / 77,2 | 84,0 / 100,0 | 0,0 / 100,0 | 0,0 / 49,9 | 0,0 / 49,9 |
| 30 min, referencia en el 10 % | 0,3 / 99,4 | 0,0 / 50,8 | 0,0 / 97,0 | 0,2 / 84,0 | 4,8 / 99,5 | 10,3 / 100,0 | 0,0 / 10,0 | 0,0 / 28,0 |
| 30 min, referencia en el 100 % | 0,3 / 99,4 | 0,0 / 50,8 | 0,0 / 97,0 | 0,2 / 84,0 | 4,8 / 99,5 | 10,3 / 100,0 | 0,0 / 100,0 | 0,0 / 100,0 |
| 30 min, 5 % de referencias erróneas | 0,3 / 99,4 | 0,0 / 50,8 | 0,0 / 97,0 | 0,2 / 84,0 | 4,8 / 99,5 | 10,3 / 100,0 | 5,0 / 49,9 | 3,1 / 79,6 |
| 30 min, 5 % de cambios de vehículo | 0,3 / 99,4 | 0,0 / 50,5 | 0,0 / 97,0 | 0,2 / 84,0 | 4,8 / 99,5 | 10,3 / 100,0 | 0,0 / 49,9 | 0,0 / 79,0 |

## Conclusiones

- **Seguir todo el recorrido no resuelve la ambigüedad.** `tracked` falla casi tanto como `nearest`: un retraso constante encaja igual de bien en todas las rondas.
- **Con un retraso igual a la frecuencia, todos los viajes que confirma el código actual son erróneos**, tanto con un autobús cada 10 minutos como cada 30.
- **`guarded` reduce los errores con mucha frecuencia, pero no los elimina.** Con un autobús cada 10 minutos y retraso fuerte solo enlaza el 1,7 % de las recepciones, y el 3,7 % de esos enlaces es falso. Con 20 semillas no aparecía ninguno.
- **La hora de salida no identifica el viaje por sí sola**, porque tiene la misma ambigüedad que el resto de horas.
- **Contar salidas funciona solo si no hay cancelaciones.** Una sola sin aviso desplaza todos los viajes siguientes. Con mucha frecuencia también falla si un autobús adelanta a otro.
- **Una referencia externa correcta sí resuelve el caso difícil.** En este escenario, con la rotación y el vehículo conocidos, una referencia en el 10 % de los viajes da entre un 28 % y un 32 % de cobertura; en la mitad, entre el 78 % y el 87 % en la mayoría de los casos.
- **La calidad de la referencia limita el resultado.** Una errónea se propaga por la rotación, y los cambios de vehículo sin aviso también crean enlaces falsos.
- **Las cancelaciones, el bucle y las recepciones perdidas** apenas cambian los errores de `current`, pero perder recepciones reduce su cobertura.

## Sin simular

Varias variantes de una misma línea, geometría incompleta, medianoche, cambio de hora, recepciones repetidas, refuerzos, viajes parciales y retrasos medidos en la realidad.
