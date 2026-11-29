# Documento Técnico Académico: Secciones 4.2.1 – 4.2.3
## Proyecto de Big Data y Machine Learning: Detección de Sujetos sin Capacidad Operativa (SSCO)
### Autor: Desarrollador A (Ingeniería de Datos y Modelado Predictivo)
### Formato y Estilo: Citas en APA 7.ª edición

---

## 4.2.1 Definición del Problema de Modelado

### A. Grano y Formulación del Problema
El objetivo central del sistema predictivo es mitigar el fraude tributario asociado a empresas de fachada o instrumentales que emiten comprobantes de pago falsos sin contar con infraestructura económica real, clasificadas bajo el régimen legal peruano como **Sujetos sin Capacidad Operativa (SSCO)** (Decreto Legislativo N.º 1532, 2022).

Para modelar este fenómeno analíticamente en una arquitectura de Big Data y Machine Learning (PySpark en EMR para curado y Spark MLlib en Amazon SageMaker para modelado), se define un problema de **aprendizaje supervisado de clasificación binaria y ordenamiento de riesgo (ranking)** con un grano estricto de:
$$\text{Grano} = 1 \text{ fila por cada RUC único (Registro Único de Contribuyentes)}$$

El modelo no busca dictar sentencias administrativas irrevocables, sino generar un puntaje de propensión continuo $S_i \in [0, 1]$ y un ranking de riesgo ordinal descendente $\text{rank}_i \in \{1, 2, \dots, N\}$ para priorizar las acciones de fiscalización y auditoría de campo de la administración tributaria dentro de su restricción presupuestaria y operativa (Hand, 2009).

### B. Definición de la Variable Objetivo (Label)
La variable dependiente binaria $Y_i \in \{0, 1\}$ se define de forma objetiva e incorruptible:
$$Y_i = \begin{cases} 1 & \text{si el RUC } i \text{ figura en la lista oficial de SSCO publicada por SUNAT al 30 de septiembre de 2026} \\ 0 & \text{en caso contrario} \end{cases}$$

Esta formulación evita la circularidad que introduciría etiquetar a las empresas mediante reglas heurísticas subjetivas (e.g. marcar como sospechoso a quien tenga `Condicion = 'NO HABIDO'`), garantizando que la verdad terreno (*ground truth*) proviene de resoluciones de determinación firmes emitidas por la autoridad tributaria.

### C. Población Objetivo y Criterios de Exclusión
La población bajo estudio comprende la totalidad del tejido empresarial registrado en el Padrón RUC nacional al cierre del corte temporal, con una exclusión crítica y fundamentada:
1. **Exclusión Estricta de PRICOS (Principales Contribuyentes):** Los contribuyentes incorporados al directorio de PRICOS representan grandes corporaciones sujetas a auditorías continuas y esquemas de control diferenciados. Mezclarlos con el universo general distorsionaría los patrones de riesgo de las empresas fantasma (que típicamente operan como medianas o pequeñas firmas no fiscalizadas de oficio). La exclusión se realiza mediante un anti-join estricto contra `silver/pricos`.
2. **Inclusión de No Contratistas Estatales:** A diferencia de formulaciones preliminares que restringían el estudio únicamente a proveedores del Estado, la población final abarca a **todo el padrón**. La contratación pública se modela como un conjunto de predictores continuos (`contrata_con_estado`, `monto_total_soles`, `n_ordenes`), evitando el sesgo de selección muestral (Heckman, 1979).

   La contratación con el Estado no se asume como señal de riesgo: la incidencia de SSCO entre contratistas (≈ 0,009 %, con unos 45 positivos) frente al resto del padrón (≈ 0,0056 %) implica una razón de apenas 1,6 veces. El modelo se entrena con todo el padrón y el desempeño se reporta en dos cortes: **todos los RUC** y **solo contratistas** (`por_segmento.CONTRATISTAS`). El segundo corte cuenta con muy pocos positivos, por lo que sus métricas se marcan con `advertencia_pocos_positivos` y deben leerse con cautela.

### D. Corte Temporal y Horizonte de Predicción (Prevención de Circularidad)
Para garantizar validez temporal prospectiva y erradicar cualquier forma de fuga de información (*temporal leakage*), se implementa un diseño de corte cerrado retrospectivo (**Decisión D3**):
- **Ventana de Observación de Features:** Padrón RUC snapshot al **30 de junio de 2025** (`mes_referencia = '202506'`) y Órdenes de Compra del SEACE adjudicadas entre el **1 de enero de 2025 y el 30 de junio de 2025** (`fecha_de_emision <= '2025-06-30'`).
- **Ventana de Etiquetado del Label:** Registro oficial de SSCO consolidado al **30 de septiembre de 2026**.
- **Horizonte Predictivo:** Existe un lapso de **15 meses** entre la última fecha de observación visible para los algoritmos y la fecha del evento de etiquetado. Por ende, los modelos simulan exactamente la capacidad de alerta temprana de SUNAT con más de un año de anticipación.

---

## 4.2.2 Datos y Features

### A. Catálogo Resumido de Variables Predictoras
Las variables se agrupan en cuatro dimensiones operativas fundamentales: capacidad operativa registral, perfil de contratación pública, ratios de inconsistencia y contexto territorial regional.

| Variable | Tipo de Dato | Fuente Primaria | Ventana Temporal | Nulos y Tratamiento | Riesgo de Fuga |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `nro_trabajadores` | Numérica | Padrón RUC | Jun-2025 | Imputación mediana + bandera `sin_trabajadores` | Bajo |
| `sin_trabajadores` | Binaria (0/1) | Padrón RUC | Jun-2025 | Cero (ausencia de personal) | Bajo |
| `tipo_contribuyente` | Categórica | Padrón RUC | Jun-2025 | Imputa `"DESCONOCIDO"` | Bajo |
| `departamento` | Categórica | Padrón RUC | Jun-2025 | OHE top-30 en train / `"DESCONOCIDO"` | Bajo |
| `ciiu_principal` | Categórica | Padrón RUC | Jun-2025 | OHE top-30 en train / infrecuentes | Bajo |
| `n_actividades` | Numérica | Padrón RUC | Jun-2025 | Valor entero $\ge 1$ | Bajo |
| `contrata_con_estado` | Binaria (0/1) | SEACE | Ene–Jun 2025 | Cero si no registra compras | Bajo |
| `n_ordenes` | Numérica | SEACE | Ene–Jun 2025 | Log1p + Imputación mediana | Bajo |
| `monto_total_soles` | Numérica | SEACE | Ene–Jun 2025 | Log1p + Imputación mediana | Bajo |
| `monto_mediano_soles`| Numérica | SEACE | Ene–Jun 2025 | Log1p + Imputación mediana | Bajo |
| `monto_maximo_soles` | Numérica | SEACE | Ene–Jun 2025 | Log1p + Imputación mediana | Bajo |
| `n_entidades_distintas`| Numérica | SEACE | Ene–Jun 2025 | Log1p + Imputación mediana | Bajo |
| `pct_monto_en_entidad_principal` | Numérica | SEACE | Ene–Jun 2025 | Imputación mediana | Bajo |
| `pct_ordenes_anuladas`| Numérica | SEACE | Ene–Jun 2025 | Cero si no contrata | Bajo |
| `antiguedad_contratacion_estado_dias` | Numérica | SEACE | Ene–Jun 2025 | Log1p + Imputación mediana | Bajo |
| `monto_por_trabajador`| Numérica | Calculada | Ene–Jun 2025 | Log1p + Imputación mediana | Bajo |
| `informalidad_epen_departamento` | Numérica | INEI EPEN | Encuesta 2025 | Mediana regional | Bajo |
| `Estado` | Categórica | Padrón RUC | Jun-2025 | Imputa `"DESCONOCIDO"` | **ALTO (Solo V1)** |
| `Condicion` | Categórica | Padrón RUC | Jun-2025 | Imputa `"DESCONOCIDO"` | **ALTO (Solo V1)** |

### B. Auditoría de Fuga y Justificación de las Variantes V1 vs. V2
Siguiendo las mejores prácticas metodológicas en Machine Learning aplicado al sector público (Kaufman et al., 2012):
- **Variante V2 (Oficial y Defendible):** Excluye formalmente las columnas registrales `Estado` y `Condicion`. La auditoría identificó que transiciones registrales como `BAJA DE OFICIO` o `NO HABIDO` suelen ser consecuencias ex-post de las indagaciones preliminares de SUNAT. Entrenar con ellas generaría una métrica artificialmente inflada que fallaría al predecir empresas que aparentan normalidad documental al momento de operar.
- **Variante V1 (Techo Experimental):** Mantiene `Estado` y `Condicion` como benchmark técnico para medir la pérdida de rendimiento que implica aislar las variables sintomáticas y auditar la resiliencia de las señales transaccionales puras.

### C. Prevalencia y Desbalance Extremo de Clases
En el corte de junio 2025 sobre el padrón depurado sin PRICOS, la cantidad de positivos SSCO identificados es del orden de 764 casos frente a más de 140,000 entidades no catalogadas como SSCO, lo que representa una **prevalencia inferior al 0.55%** ($\pi < 0.0055$). Este desbalance extremo condiciona directamente el diseño de la validación cruzada y las métricas de evaluación.

---

## 4.2.3 Modelado

### A. Entrenamiento con Spark MLlib en Amazon SageMaker
El modelo se implementa con **Apache Spark MLlib** (`src/models/train.py`). Tras el curado del Step 06 (`model_inputs`, 1 fila por RUC, sin PRICOS), lo que se ajusta en cada ronda es una muestra de todos los positivos más 200 negativos por positivo (~138 mil filas), un volumen que cabe en una sola máquina. Por eso Spark corre en **modo local** (`local[*]`) dentro de un SageMaker Training Job de una instancia (`ml.m5.4xlarge`), sobre la imagen oficial de scikit-learn: Java 17 llega por pip (`jdk4py`) y scikit-learn solo se usa para las métricas de evaluación. Las validaciones de cada fold se puntúan completas, con la prevalencia real.

### B. Arquitectura del Pipeline en MLlib
Para asegurar reproducibilidad y prevenir fuga desde `test` (o desde el fold de validación) hacia lo que se ajusta, cada ajuste arma un `Pipeline` de MLlib cuyas constantes (medianas, topes, categorías) salen solo de los datos de ese ajuste:

```
                    ┌─────────────────────────────────────────────────────┐
                    │   model_inputs (train de la ronda, submuestreado)   │
                    │  + te_ciiu, te_ciiu_depto, te_cohorte_ruc (fuera    │
                    │    de fold, calculadas sobre la población completa) │
                    └──────────────────────────┬──────────────────────────┘
                                               │
                                               ▼
                    ┌─────────────────────────────────────────────────────┐
                    │ SQLTransformer: banderas de nulo, winsor p99.5      │
                    │ (solo LR), log1p en montos/conteos, "DESCONOCIDO"   │
                    └──────────────┬───────────────────────┬──────────────┘
                                   │                       │
           [Variables Numéricas]   │                       │   [Variables Categóricas]
                                   ▼                       ▼
         ┌──────────────────────────────────┐    ┌──────────────────────────────────┐
         │      Imputer(strategy=median)    │    │  StringIndexer(frequencyDesc,    │
         └─────────────────┬────────────────┘    │  handleInvalid=keep) + tope de   │
                           │                     │  categorías (25 depto., 30 resto)│
                           │                     │  + OneHotEncoder                 │
                           │                     └─────────────────┬────────────────┘
                           └───────────────────┬───────────────────┘
                                               ▼
                    ┌─────────────────────────────────────────────────────┐
                    │  VectorAssembler  →  StandardScaler (solo LR)       │
                    └──────────────────────────┬──────────────────────────┘
                                               ▼
                    ┌─────────────────────────────────────────────────────┐
                    │ LogisticRegression / DecisionTree / RandomForest /  │
                    │ GBTClassifier (weightCol balanceado si usa_pesos)   │
                    └─────────────────────────────────────────────────────┘
```

El modelo final se guarda como `PipelineModel` junto con las tablas de target encoding (parquet) en `model.tar.gz`.

> **Justificación del uso de StandardScaler en LogisticRegression:** la penalización L2 (`regParam`) suma los coeficientes al cuadrado; sin estandarizar, las variables de escala muy grande (p. ej. `monto_total_soles`) quedarían penalizadas de forma desproporcionada. Por eso el pipeline estandariza solo antes de `LogisticRegression` (con `standardization=false` en el estimador, para no hacerlo dos veces). Los árboles son invariantes ante transformaciones monótonas y prescinden del escalador.

### C. Tratamiento del Desbalance: Pesos de Clase vs. Algoritmos de Resampling
En escenarios con prevalencia ínfima ($\pi < 0.55\%$), se adoptó **pesos de clase inversos a la frecuencia** (columna `weightCol`, calculada sobre la muestra que se ajusta) en lugar de sobremuestreo sintético (SMOTE; Chawla et al., 2002):
$$w_{y=1} = \frac{N_{\text{total}}}{2 \cdot N_{\text{pos}}}, \quad w_{y=0} = \frac{N_{\text{total}}}{2 \cdot N_{\text{neg}}}$$
- **Justificación Metodológica:** Técnicas como SMOTE sintetizan instancias artificiales interpolando entre k-vecinos más cercanos. En espacios de alta dimensionalidad con atributos categóricos (CIIU, departamento, tipo de contribuyente), la interpolación sintética genera entidades fantasma con combinaciones económicas irreales e inexistentes en el ecosistema tributario nacional.
- Los pesos de clase se aplican **exclusivamente a la función de pérdida del estimador durante el entrenamiento** y nunca alteran el cálculo del ranking, preservando intacta la distribución poblacional real sobre el evaluador de métricas.

### D. Esquema de Validación Cruzada: 5 Folds Predefinidos por RUC
Se descarta cualquier partición aleatoria ingenua. La estrategia de validación se fundamenta en:
1. **Partición 80% Train / 20% Test:** Conducida por un hash determinista con semilla fija ($42$) en el Step 06. El conjunto de prueba (`test`) permanece estrictamente bajo llave (*hold-out*, identificado con `fold = -1`) y jamás interviene en la selección de hiperparámetros ni en el ajuste de transformadores.
2. **Validación cruzada con folds predefinidos:** dentro de `train` se usan los 5 folds ($0$ a $4$) precalculados en el Step 06. Para cada combinación de hiperparámetros se ajusta con 4 folds y se valida el quinto, siempre con las mismas particiones. En la ronda que valida el fold $j$, el target encoding trata esas filas como no vistas, así sus etiquetas no entran en las tasas que ve el ajuste.

### E. Métrica de Optimización: Recall@1 % y PR-AUC (Average Precision) frente a ROC-AUC
Siguiendo las demostraciones de Saito y Rehmsmeier (2015), en contextos de prevalencia ínfima ($\pi < 1\%$), el área bajo la curva ROC (**ROC-AUC**) es engañosamente optimista debido a la enorme masa de verdaderos negativos que comprime la tasa de falsos positivos ($\text{FPR} = \frac{\text{FP}}{\text{FP} + \text{TN}} \approx 0$).

Por tanto, cada combinación se evalúa en la CV con el **recall en el 1 % de RUC con mayor score** (la capacidad de fiscalización) y, para desempatar, con el **PR-AUC (Average Precision)**. Con empates de score en el corte (hojas de un árbol), el recall es el valor esperado: las plazas restantes se reparten entre los empatados.

### F. Matriz Completa de Experimentos y Criterio de Selección

| ID Corrida | Algoritmo (MLlib) | Variante Features | Pesos de Clase | Prioridad | Grilla |
| :--- | :--- | :--- | :--- | :--- | :--- |
| **E1** / **E2** | LR | **V2** | Sí / No | **MUST** | `regParam` ∈ {2.4e-4, 7.2e-5, 2.4e-5, 7.2e-6} (≈ $C$ ∈ {0.03, 0.1, 0.3, 1}) |
| **E3** / **E4** | DT | **V2** | Sí / No | **MUST** | `maxDepth` ∈ {5, 6, 8} × `minInstancesPerNode` ∈ {50, 200} × `impurity` ∈ {gini, entropy} |
| **E5** / **E6** | RF | **V2** | Sí / No | **SHOULD** | 300 árboles × `maxDepth` ∈ {8, 16} × `minInstancesPerNode` ∈ {50, 200} |
| **E7** / **E8** | GBT | **V2** | Sí / No | **SHOULD** | 200 iteraciones × `stepSize` ∈ {0.05, 0.1} × `maxDepth` ∈ {4, 5} |

**Regla de Decisión para la Elección del Modelo Oficial** (`seleccionar_modelo_campeon`):
1. Son candidatas las corridas V2 que terminaron con éxito, con o sin pesos.
2. Gana el mayor recall@1 % medio en la validación cruzada.
3. Si empatan, decide el mayor PR-AUC medio en la validación cruzada.
4. Si siguen empatadas, rige la Navaja de Ockham: se elige la Regresión Logística.

---

### G. Líneas de trabajo futuras: variables más cercanas al concepto de SSCO

Para el ~96 % de RUC sin contratos con el Estado, el modelo depende solo de las variables del Padrón, que discriminan poco. Las variables que más se acercan al concepto de falta de capacidad operativa son las que cruzan lo contratado con la planilla declarada:

- **Monto contratado por trabajador** (`monto_por_trabajador`) junto con la marca de `nro_trabajadores = 0` (`sin_trabajadores`). Ya están en el catálogo; queda revisar cómo se trata el cociente cuando no hay trabajadores.
- **Número de entidades distintas** (`n_entidades_distintas`) y **concentración en una sola entidad** (`pct_monto_en_entidad_principal`). También ya están en el catálogo.

Estas variables solo aportan información a los contratistas, que son una minoría con muy pocos positivos (ver sección 4.2.1.C). Su evaluación pertenece a la fase de 7 semanas y debe reportarse con el corte "solo contratistas" y sus advertencias de baja cantidad de positivos, sin presentarla como mejora establecida.

## Referencias Bibliográficas (APA 7.ª edición)

- Chawla, N. V., Bowyer, K. W., Hall, L. O., & Kegelmeyer, W. P. (2002). SMOTE: Synthetic minority over-sampling technique. *Journal of Artificial Intelligence Research*, 16, 321–357. https://doi.org/10.1613/jair.953
- Decreto Legislativo N.º 1532. (2022). *Decreto Legislativo que regula el procedimiento de atribución de la condición de sujeto sin capacidad operativa*. Diario Oficial El Peruano.
- Hand, D. J. (2009). Measuring classifier performance: A coherent alternative to the area under the ROC curve. *Machine Learning*, 77(1), 103–123. https://doi.org/10.1007/s10994-009-5119-5
- Heckman, J. J. (1979). Sample selection bias as a specification error. *Econometrica*, 47(1), 153–161. https://doi.org/10.2307/1912352
- Kaufman, S., Rosset, S., Perlich, C., & Stitelman, O. (2012). Leakage in data mining: Formulation, detection, and avoidance. *ACM Transactions on Knowledge Discovery from Data (TKDD)*, 6(4), 1–21. https://doi.org/10.1145/2382577.2382579
- Saito, T., & Rehmsmeier, M. (2015). The precision-recall plot is more informative than the ROC plot when evaluating binary classifiers on imbalanced datasets. *PLOS ONE*, 10(3), e0118432. https://doi.org/10.1371/journal.pone.0118432
