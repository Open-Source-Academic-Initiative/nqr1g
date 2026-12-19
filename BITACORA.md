# Bitácora de nqr1g

## 19 de diciembre de 2026 · Corrección de las consultas y su presentación

El buscador permite consultar por nombre, nombre exacto o documento. Las cuantías del contrato de SECOP I se presentan solo al conseguir un cruce inequívoco con la fuente directa. Si el registro de Integrado carece de respaldo, se señala expresamente. Un fallo parcial conserva las filas disponibles de la primera página sin presentar un total.

**Estado** · Implementado y verificado en el entorno local. No se publicó una imagen ni se modificó el servicio productivo.

### Evidencia y decisiones

Se partió de la revisión `4242dd76569951786ec83ce63df2c2abb370c204`. Las huellas de los archivos de Git coincidieron con el inventario de la auditoría. Los insumos se conservan en la carpeta hermana `auditoria-nqr1g-2026-12-19/evidencia`. El [manual](README.md) incluye las instrucciones de reproducción.

| Síntoma | Causa y corrección | Comprobación |
| --- | --- | --- |
| Valores distintos para una misma constancia | En la muestra, el valor de Integrado coincide con el presupuesto. Se contrasta por lotes con la constancia, el proceso, la firma, el nombre, el tipo y número de documento. Se rechazan relaciones múltiples o versiones incompatibles. | 60 cruces. Presupuesto de $610.496.706, firma por $564.578.527 y valor con adiciones de $582.359.118. Hubo 23 diferencias frente a la firma. |
| El identificador de contrato aparecía como proceso | La referencia de la entidad y la clave contractual de SECOP II son distintas. La consulta por identificador de proceso no encontró los ejemplos. El campo `proceso_de_compra` coincidió con `id_del_portafolio` en los dos controles. | Para `CO1.PCCNTR.8745296`, el portafolio `CO1.BDOS.9331080` llevó al proceso `CO1.REQ.9499886`. Para `CO1.PCCNTR.8121017`, se obtuvo `CO1.REQ.8552835` y dos participantes. Faltó la coincidencia en Proveedores para el último caso. |
| Filas omitidas y repetidas | La segunda ordenación textual alteraba los empates de Socrata. Se mantuvo su orden nativo con prioridad fija de origen. La frontera usa fecha, origen e identificador y se invierte al regresar. | La captura de 100 filas pasó de 72 a 100 identificadores únicos. Se probaron los dos sentidos con páginas de 1, 2, 7, 10 y 23 filas. |
| Cero al fallar una fuente y páginas vacías con conteos positivos | Se confundían resultados vacíos con respuestas inválidas. Se separaron las fallas, el conteo opcional y el estado parcial. | Pruebas de respuesta corta, total inválido, HTTP 202, espera en cola, interrupción de una fuente, distinta fecha de actualización y recuperación. |
| Trabajo repetido | Se contaba y se descargaba el prefijo completo para cada página. Los enlaces habituales piden hasta una fila adicional por fuente. Las fichas de SECOP II se consultan al abrirlas. | Por NIT en 2025 se obtuvieron 248 filas únicas en cinco páginas de 50, 50, 50, 50 y 48. Al regresar se recuperó exactamente la cuarta. Se contrastaron las 60 filas de SECOP I. |
| Aviso de cierre en cuatro procesos | Con Gunicorn 25.1.0 y el adaptador de Uvicorn 0.41.0 se observó el error de descriptor 9 tanto con descriptor heredado como con TCP. El servidor ASGI nativo de Gunicorn cerró sin el aviso. | Prueba local sobre TCP con cuatro procesos, revisión correcta, diez solicitudes y contador agregado de diez. El servidor de prueba se cerró. No se comprobó la imagen. |

### Cobertura y límites de las mediciones

- Primera página por nombre exacto de SEGUROS DEL ESTADO S.A. para 2017. De 49 filas de SECOP I, siete tuvieron cruce directo. También respondió SECOP II con una fila visible. Se conserva la consulta histórica.
- Por nombre exacto de LA PREVISORA S.A. COMPAÑIA DE SEGUROS para 2024 se obtuvieron 20 filas de SECOP I y 20 cruces. Se conserva la grafía literal consultada. Por número empresarial de la auditoría en 2025, se obtuvieron 13 cruces en las primeras 50 filas.
- Los tres controles de primera página en el entorno limpio tardaron 0,998 s, 0,399 s y 0,395 s respectivamente. Son observaciones puntuales sin token. No son percentiles, comparación controlada de rendimiento ni garantía de servicio. El filtro libre OpenSAI para 2026 agotó el plazo de SECOP I y la pantalla presentó el aviso de cobertura parcial. Las cabeceras advirtieron de posible desfase.
- Se utilizaron los conjuntos `rpmr-utcd`, `f789-7hwg`, `jbjy-vk9h`, `p6dx-8zbt`, `qmzu-gj57` y `ceth-n4bn`. La Tienda Virtual sigue aparte del buscador de contratos por su distinta unidad de registro y el rezago documentado. Falta otro corte de actualización para probar estabilidad histórica. No se verificaron expedientes individuales.
- Fable, modelo `claude-fable-5-2`, revisó el diseño de paginación a partir de un resumen. Se probaron empates, regreso, cambios de versión y ambigüedad. El predicado de un mismo origen admite cualquier fecha anterior y restringe el identificador únicamente cuando las fechas son iguales. La fecha de la fuente secundaria se informa por página. La frontera solo cubre las fuentes que determinan el orden.

### Entorno y aceptación

Python 3.12.3, FastAPI 0.129.0, HTTPX 0.28.1 y Jinja2 3.1.6. Las 16 pruebas iniciales se adaptaron a la consulta sin conteo obligatorio y a las filas de Python. Pasaron 32 pruebas locales y dos controles adicionales con la captura. Se revisaron los resultados en Firefox sin interfaz a 1390 y 410 píxeles. Las capturas parciales de auditoría no incluyen todos los campos de texto. La lectura en vivo confirmó la proyección completa.

La propuesta de actualización del flujo de despliegue se revisó localmente mediante análisis de YAML y sintaxis de los comandos. Se corrigió un argumento que YAML interpretaba como un separador. Docker denegó el acceso al socket local incluso con ejecución fuera del entorno restringido. Quedan pendientes la construcción de la imagen, la ejecución de GitHub Actions, la verificación del servicio real y la decisión de promoción. No se usaron privilegios de administrador.

### Publicación de la aplicación

GitHub rechazó el envío que incluía cambios en `.github/workflows/deploy.yml` por falta del permiso `workflow`. La rama de la aplicación parte de `401fbde` y conserva el flujo de esa revisión. Los cambios de automatización quedan pendientes de revisión y aplicación desde la interfaz web de GitHub. El flujo vigente solo se activa al enviar cambios a `production`.
