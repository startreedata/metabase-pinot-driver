;;
;; Licensed under the Apache License, Version 2.0 (the "License");
;; you may not use this file except in compliance with the License.
;; You may obtain a copy of the License at

;;     http://www.apache.org/licenses/LICENSE-2.0

;; Unless required by applicable law or agreed to in writing, software
;; distributed under the License is distributed on an "AS IS" BASIS,
;; WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
;; See the License for the specific language governing permissions and
;; limitations under the License.
;;
(ns metabase.driver.pinot.query-processor
  (:require
   [clojure.string :as str]
   [metabase.driver.common :as driver.common]
   [metabase.driver.sql.query-processor :as sql.qp]
   [metabase.lib.metadata :as lib.metadata]
   [metabase.query-processor.error-type :as qp.error-type]
   [metabase.query-processor.store :as qp.store]
   [metabase.util :as u]
   [metabase.util.date-2 :as u.date]
   [metabase.util.i18n :refer [tru]]
   [metabase.util.log :as log]))

(set! *warn-on-reflection* true)

(def ^:private truncate-takes-time-config?
  ;; Metabase 0.65 made util.date-2/truncate require a leading time-config map
  ;; {:start-of-week ...}; 0.63/0.64 accept [t unit]. Detect the active arity once at load.
  (not (some #(= 2 (count %)) (:arglists (meta #'u.date/truncate)))))

(def ^:private start-of-week-setting
  ;; Read the :start-of-week Setting the same way core does, resolved lazily and defensively:
  ;; the settings namespace moved across versions (metabase.settings.core vs legacy
  ;; metabase.models.setting) and the registry may be unavailable, so any resolution or lookup
  ;; failure falls back to nil and lets time-config apply its :sunday default.
  (delay
    (try
      (when-let [get-value (some requiring-resolve
                                 '[metabase.settings.core/get-value-of-type
                                   metabase.models.setting/get-value-of-type])]
        (get-value :keyword :start-of-week))
      (catch Throwable _ nil))))

(defn- time-config
  "Build the 0.65 time-config, honoring an explicit [[driver.common/*start-of-week*]] override, then
  the :start-of-week Setting, then Metabase's :sunday default. start-of-week only affects :week units."
  []
  {:start-of-week (or driver.common/*start-of-week* @start-of-week-setting :sunday)})

(defn- truncate
  "Truncate temporal value `t` to `unit`, bridging the 0.63/0.64 ([t unit]) and 0.65
  ([time-config t unit]) `util.date-2/truncate` signatures."
  [t unit]
  (if truncate-takes-time-config?
    (u.date/truncate (time-config) t unit)
    (u.date/truncate t unit)))

(def ^:private ^:dynamic *query*
  "The INNER part of the query currently being processed.
   (`:settings` is merged in from the outer query as well so we can access timezone info)."
  nil)


(defmulti ^:private ->rvalue
  "Convert something to an 'rvalue`, i.e. a value that could be used in the right-hand side of an assignment expression.

    (let [x 100] ...) ; x is the lvalue; 100 is the rvalue"
  {:arglists '([x])}
  (fn [value]
    (if (and (sequential? value) (keyword? (first value)))
      (first value)
      (class value))))

(defmethod ->rvalue nil
  [_]
  "NULL")

(defmethod ->rvalue Object
  [this]
  this)

(defmethod ->rvalue String
  [value]
  (str "'" value "'"))

(defmethod sql.qp/inline-value [:pinot java.lang.String]
  [_driver value]
  (str "'" value "'"))

(def ^:private temporal-unit->pinot-unit
  {:second  "second"
   :minute  "minute"
   :hour    "hour"
   :day     "day"
   :week    "week"
   :month   "month"
   :quarter "quarter"
   :year    "year"})

(defn- quote-identifier
  [identifier]
  (str "\"" (str/replace (str identifier) #"\"" "\"\"") "\""))

(defn- sql-string
  [value]
  (str "'" (str/replace (str value) #"'" "''") "'"))

(defn- field-metadata
  [field-id]
  (when (integer? field-id)
    (lib.metadata/field (qp.store/metadata-provider) field-id)))

(defn- resolve-field-name
  [field-id options]
  (cond
    ;; Integer field IDs from Metabase's internal field references
    (integer? field-id)
    (let [resolved-name (:name (field-metadata field-id))]
      (log/debugf "Resolved field ID %s to name: %s" field-id resolved-name)
      resolved-name)

    ;; String field IDs from dropdown variables from other questions
    ;; This is crucial for making dropdown variables work correctly
    (string? field-id)
    (do
      (log/debugf "Using field name directly: %s" field-id)
      field-id)

    ;; Field names from options map (fallback)
    (map? options)
    (let [resolved-name (:name options)]
      (log/debugf "Resolved field from options: %s" resolved-name)
      resolved-name)

    ;; Fallback for unknown field types
    :else
    (let [resolved-name (str "unknown-field-" field-id)]
      (log/debugf "Using fallback field name: %s" resolved-name)
      resolved-name)))

(defn- temporal-unit
  [options]
  (when-let [unit (:temporal-unit options)]
    (when-not (= unit :default)
      (temporal-unit->pinot-unit (keyword unit)))))

(defn- pinot-time-unit-from-format
  [format]
  (when-let [[_ unit] (and (string? format)
                           (re-find #"(?i)^\d+:([A-Z]+):EPOCH$" format))]
    (u/upper-case-en unit)))

(defn- pinot-input-time-unit
  [field-info]
  (or (pinot-time-unit-from-format (:format field-info))
      (when (= "TIMESTAMP" (:database-type field-info))
        "MILLISECONDS")
      "MILLISECONDS"))

(defn- temporal-expression
  [field-name field-info unit]
  (let [timezone (or (get-in *query* [:settings :report-timezone])
                     (get-in *query* [:settings :timezone])
                     "UTC")]
    (str "DATETRUNC("
         (sql-string unit) ", "
         (quote-identifier field-name) ", "
         (sql-string (pinot-input-time-unit field-info)) ", "
         (sql-string timezone) ", "
         (sql-string "MILLISECONDS")
         ")")))

(defn- temporal-alias
  [field-name unit]
  (str field-name "__" unit))

(defn- clause-arguments
  "Return clause arguments for both legacy clauses and MBQL 5 clauses, whose second item is an options map."
  [clause]
  (let [args (next clause)]
    (if (map? (first args))
      (next args)
      args)))

(defn- field-id+options
  [[_ second-value third-value]]
  (if (map? second-value)
    [third-value second-value]
    [second-value third-value]))

(defn- resolve-field
  [field-clause]
  (log/debugf "resolve-field called with field-clause: %s (type: %s)" field-clause (type field-clause))
  (if (and (sequential? field-clause) (>= (count field-clause) 2))
    (let [op (first field-clause)]
      (cond
        ;; Handle function calls like [:lower [:field ...]] for case-insensitive search
        ;; This is used by search box filters to enable case-insensitive LIKE operations
        (= op :lower)
        (let [inner-field (first (clause-arguments field-clause))]
          (log/debugf "Processing lower function on field: %s" inner-field)
          (str "LOWER(" (resolve-field inner-field) ")"))

        ;; Handle regular field references
        :else
        (let [[field-id options] (field-id+options field-clause)
              field-info (field-metadata field-id)
              field-name (resolve-field-name field-id options)
              resolved-field (if-let [unit (temporal-unit options)]
                               (temporal-expression field-name field-info unit)
                               (quote-identifier field-name))]
          (log/debugf "resolve-field result: %s" resolved-field)
          resolved-field)))
    (do
      (log/errorf "Invalid field clause structure: %s" field-clause)
      (throw (ex-info "Invalid field clause structure" {:field-clause field-clause})))))

(defn- resolve-select-field
  [field-clause]
  (let [field-expression (resolve-field field-clause)
        [field-id options] (field-id+options field-clause)]
    (if (and (sequential? field-clause)
             (= :field (first field-clause))
             (temporal-unit options))
      (let [field-name (resolve-field-name field-id options)]
        (str field-expression " AS " (quote-identifier (temporal-alias field-name (temporal-unit options)))))
      field-expression)))

(defn- resolve-value
  "Convert a filter value into the Pinot-ready representation. Delegates to `->rvalue` so we correctly handle
   strings, numbers, datetimes, and wrapped MBQL value clauses."
  [value-struct]
  (->rvalue value-struct))

(defmethod ->rvalue :field
  [field-clause]
  (let [[id-or-name] (field-id+options field-clause)]
    (if (integer? id-or-name)
      (:name (field-metadata id-or-name))
      id-or-name)))

(defmethod ->rvalue :absolute-datetime
  [clause]
  (let [[t unit] (clause-arguments clause)]
    (u.date/format
     (if (= unit :default)
       t
       (truncate t unit)))))

;; TODO - not 100% sure how to handle times here, just treating it exactly like a date will have to do for now
(defmethod ->rvalue :time
  [clause]
  (let [[t unit] (clause-arguments clause)]
    (u.date/format (truncate t unit))))

(defmethod ->rvalue :relative-datetime
  [clause]
  (let [[amount unit] (clause-arguments clause)]
    (u.date/format (truncate (u.date/add unit amount) unit))))

(defmethod ->rvalue :value
  [clause]
  (->rvalue (first (clause-arguments clause))))

;;; ---------------------------------------------- handle-source-table -----------------------------------------------

(defn- handle-source-table
  [{source-table-id :source-table, source-query :source-query} pinot-query]
  (let [source-table-name (cond
                          ;; Direct table reference from Metabase's internal table ID
                          source-table-id
                          (let [{table-name :name} (lib.metadata/table (qp.store/metadata-provider) source-table-id)]
                            table-name)
                          
                          ;; Extract table name from native SQL when using dropdown variables from other questions
                          ;; This is essential for making dropdown variables work with source queries
                          source-query
                          (let [native-query (:native source-query)]
                            (when native-query
                              (let [from-match (re-find #"FROM\s+(\w+)" native-query)]
                                (when from-match
                                  (second from-match))))))]
    (if source-table-name
      (assoc-in pinot-query [:query :dataSource] source-table-name)
      pinot-query)))

;;; ---------------------- handle-filter. See http://pinot.io/docs/latest/querying/filters.html ----------------------
(defn- handle-filter
  [original-query pinot-query]
  ;; Extract filters from the original query and add to pinot-query
  (let [filters (:filter original-query)]
    (log/debugf "handle-filter called with filters: %s" (u/pprint-to-str filters))
    (letfn [(filter-clause [filter]
              (log/debugf "filter-clause called with filter: %s (type: %s)" filter (type filter))
              (if (vector? filter)
                (let [op (first filter)
                      args (clause-arguments filter)]
                  ;; log op and args
                  (log/debugf "Processing filter clause: %s, op: %s, args: %s" filter op args)
                  (case op
                    :and (str "(" (str/join " AND " (map filter-clause args)) ")")
                    :or (str "(" (str/join " OR " (map filter-clause args)) ")")
                    :not (str "NOT " (filter-clause (first args)))
                    :between (let [[field lower upper] args]
                                (log/debugf "Processing between filter - field: %s, lower: %s, upper: %s" field lower upper)
                                (str (resolve-field field) " BETWEEN " (resolve-value lower) " AND " (resolve-value upper)))
                    := (let [[field value] args]
                          (log/debugf "Processing equals filter - field: %s, value: %s" field value)
                          (str (resolve-field field) " = " (resolve-value value)))
                    :> (let [[field value] args]
                          (log/debugf "Processing greater than filter - field: %s, value: %s" field value)
                          (str (resolve-field field) " > " (resolve-value value)))
                    :< (let [[field value] args]
                          (log/debugf "Processing less than filter - field: %s, value: %s" field value)
                          (str (resolve-field field) " < " (resolve-value value)))
                    :<= (let [[field value] args]
                           (log/debugf "Processing less than or equal filter - field: %s, value: %s" field value)
                           (str (resolve-field field) " <= " (resolve-value value)))
                    :>= (let [[field value] args]
                           (log/debugf "Processing greater than or equal filter - field: %s, value: %s" field value)
                           (str (resolve-field field) " >= " (resolve-value value)))
                    :!= (let [[field value] args]
                           (log/debugf "Processing not equal filter - field: %s, value: %s" field value)
                           (let [resolved-value (resolve-value value)]
                             (if (= resolved-value "NULL")
                               ;; Pinot doesn't support != NULL, use IS NOT NULL instead
                               (str (resolve-field field) " IS NOT NULL")
                               (str (resolve-field field) " != " resolved-value))))
                    ;; Handle contains filter for search box functionality
                    ;; This enables partial string matching with LIKE operator and wildcards
                    :contains (let [[field value] args]
                                (log/debugf "Processing contains filter - field: %s, value: %s" field value)
                                (let [search-term (if (sequential? value)
                                                    (first (clause-arguments value))
                                                    value)
                                      like-pattern (sql-string (str "%" search-term "%"))]
                                  (log/debugf "Contains filter - search-term: %s, like-pattern: %s" search-term like-pattern)
                                  (str (resolve-field field) " LIKE " like-pattern)))
                    (do
                      (log/errorf "Unsupported filter operation: %s" op)
                      (throw (ex-info "Unsupported filter operation" {:filter filter})))))
                (do
                  (log/errorf "Invalid filter format: %s" filter)
                  (throw (ex-info "Invalid filter format" {:filter filter})))))]
      (if filters
        (let [where-clause (filter-clause filters)]
          (log/debugf "Generated where clause: %s" where-clause)
          (assoc-in pinot-query [:query :where] where-clause))
        (do
          (log/debugf "No filters found")
          pinot-query)))))

;;; ----------------------------------------------- handle-aggregation -----------------------------------------------
(defn- aggregation-expression
  [aggregation]
  (let [[agg-func options] (cond
                             (#{:aggregation :aggregation-options} (first aggregation))
                             [(second aggregation) (nth aggregation 2 nil)]

                             (map? (second aggregation))
                             [(into [(first aggregation)] (nnext aggregation)) (second aggregation)]

                             :else
                             [aggregation nil])
        [agg-type & fields] agg-func
        agg-fields (map resolve-field fields)
        expression (case agg-type
                     :count (str "COUNT(" (if (seq fields) (str/join ", " agg-fields) "*") ")")
                     :distinct (str "DISTINCTCOUNT(" (str/join ", " agg-fields) ")")
                     (str (u/upper-case-en (name agg-type)) "(" (str/join ", " agg-fields) ")"))]
    {:expression expression, :name (:name options)}))

(defn- handle-aggregations
  [original-query pinot-query]
  ;; Extract aggregations from the original query and add to pinot-query
  (let [aggregations (:aggregation original-query)]
    (log/debugf "Processing aggregations: %s" aggregations)
    (let [aggregation-clauses (map (fn [aggregation]
                                    (let [{:keys [expression name]} (aggregation-expression aggregation)]
                                      (str expression (when name
                                                        (str " AS " (if (re-matches #"[A-Za-z_][A-Za-z0-9_]*" name)
                                                                      name
                                                                      (quote-identifier name)))))))
                                   aggregations)]
      (if (seq aggregation-clauses)
        (assoc-in pinot-query [:query :aggregations] aggregation-clauses)
        pinot-query))))

;;; ------------------------------------------------ handle-breakout -------------------------------------------------
(defn- handle-breakout
  [original-query pinot-query]
  ;; Extract breakout fields from the original query and add to pinot-query
  (let [breakout (:breakout original-query)
        breakout-names (map resolve-field breakout)
        breakout-selects (map resolve-select-field breakout)]
    (if (seq breakout-names)
      (-> pinot-query
                (assoc-in [:query :group-by] breakout-names)
                (assoc-in [:query :breakout-selects] breakout-selects))
            pinot-query)))

;;; ------------------------------------------------ handle-order-by -------------------------------------------------
(defn- referenced-aggregation
  [original-query field]
  (let [reference (first (clause-arguments field))]
    (if (integer? reference)
      (nth (:aggregation original-query) reference)
      (some #(when (= reference (:lib/uuid (second %))) %) (:aggregation original-query)))))

(defn- handle-order-by
  [original-query pinot-query]
  ;; Extract order by fields from the original query and add to pinot-query
  (let [order-by (:order-by original-query)
        order-by-clauses (map (fn [order-clause]
                                (let [direction (first order-clause)
                                      field (first (clause-arguments order-clause))
                                      field-name (if (= :aggregation (first field))
                                                   (:expression (aggregation-expression
                                                                 (referenced-aggregation original-query field)))
                                                   (resolve-field field))]
                                  (str field-name " " (name direction))))
                              order-by)]
    (if (seq order-by-clauses)
      (assoc-in pinot-query [:query :order-by] order-by-clauses)
      pinot-query)))

;;; ------------------------------------------------- handle-fields --------------------------------------------------

(defn- handle-fields
  [original-query pinot-query]
  ;; Extract fields from the original query and add to pinot-query
  (let [fields (:fields original-query)
        field-names (map resolve-select-field fields)]
    (if (seq field-names)
      (assoc-in pinot-query [:query :columns] field-names)
      (assoc-in pinot-query [:query :columns] []))))

;;; -------------------------------------------------- handle-limit --------------------------------------------------

(defn- handle-limit
  [original-query pinot-query]
  ;; Extract limit from the original query and add to pinot-query
  (let [limit (:limit original-query)]
    (if limit
      (assoc-in pinot-query [:query :limit] limit)
      pinot-query)))

;;; -------------------------------------------------- handle-page ---------------------------------------------------

;; TODO - no real way to implement this DB side, probably have to do Clojure-side w/ `take`/`drop`

(defn- handle-page
  [original-query pinot-query]
  ;; Extract page information (offset) and add to pinot-query
  (let [page (:page original-query)
        limit (get-in pinot-query [:query :limit] 0)]
    (if page
      (assoc-in pinot-query [:query :offset] (* page limit))
      pinot-query)))

;;; -------------------------------------------------- generate-pinot-sql --------------------------------------------
(defn- generate-pinot-sql
  [pinot-query]
  ;; Generate the SQL string for Pinot from the pinot-query map
  (let [
        group-by-exists? (get-in pinot-query [:query :group-by])
        breakout-selects (or (get-in pinot-query [:query :breakout-selects])
                             (get-in pinot-query [:query :group-by]))
        select-clause (if group-by-exists?
                        (str "SELECT " (str/join ", " (concat breakout-selects (get-in pinot-query [:query :aggregations]))))
                        (if (get-in pinot-query [:query :aggregations])
                          (str "SELECT " (str/join ", " (get-in pinot-query [:query :aggregations])))
                          (str "SELECT " (str/join ", " (get-in pinot-query [:query :columns])))))
        from-clause (str "FROM " (get-in pinot-query [:query :dataSource]))
        where-clause (if-let [where (get-in pinot-query [:query :where])]
                       (str "WHERE " where)
                       nil)
        group-by-clause (if-let [group-by (get-in pinot-query [:query :group-by])]
                          (str "GROUP BY " (str/join ", " group-by))
                          nil)
        order-by-clause (if-let [order-by (get-in pinot-query [:query :order-by])]
                          (str "ORDER BY " (str/join ", " order-by))
                          nil)
        limit-clause (if-let [limit (get-in pinot-query [:query :limit])]
                       (if (get-in pinot-query [:query :offset])
                         (str "LIMIT " (get-in pinot-query [:query :offset]) ", " limit)
                         (str "LIMIT " limit))
                       nil)

        clauses (remove nil? [select-clause from-clause where-clause group-by-clause order-by-clause limit-clause])]
    (log/infof "Generated Pinot SQL: %s" (str/join " " clauses))
    (assoc-in pinot-query [:query :sql] (str/join " " clauses))))

;;; +----------------------------------------------------------------------------------------------------------------+
;;; |                                          Build + Log + Process Query                                           |
;;; +----------------------------------------------------------------------------------------------------------------+

(defn- build-pinot-query
  [original-query]
  {:pre [(map? original-query)]}
    (let [pinot-query {:query {}, :mbql? true}
          ;; log original-query
          _ (log/debugf "Original query: %s" original-query)
          ;; Extract source table name
          pinot-query (handle-source-table original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after handle-source-table: %s" pinot-query)
          ;; Extract breakout fields
          pinot-query (handle-breakout original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after handle-breakout: %s" pinot-query)
          ;; Extract aggregations
          pinot-query (handle-aggregations original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after handle-aggregations: %s" pinot-query)
          ;; Extract filter
          pinot-query (handle-filter original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after handle-filter: %s" pinot-query)
          ;; Extract order by
          pinot-query (handle-order-by original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after handle-order-by: %s" pinot-query)
          ;; Extract fields (mapping IDs to field names)
          pinot-query (handle-fields original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after select-fields: %s" pinot-query)
          ;; Handle limit if provided
          pinot-query (handle-limit original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after limit: %s" pinot-query)
          ;; Handle page if provided
          pinot-query (handle-page original-query pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after page: %s" pinot-query)
          ;; Generate Pinot SQL and set it in the query
          pinot-query (generate-pinot-sql pinot-query)
          ;; log pinot-query
          _ (log/debugf "Pinot query after generate pinot sql: %s" pinot-query)
          ]

      ;; Return the final Pinot query
      pinot-query))

(defn- mbql5-stage
  [query]
  (let [stages (:stages query)
        stage (last stages)
        source-stage (when (< 1 (count stages)) (nth stages (- (count stages) 2)))
        filters (:filters stage)]
    (cond-> (assoc stage :settings (:settings query))
      (and (= :mbql.stage/native (:lib/type source-stage))
           (:native source-stage))
      (assoc :source-query {:native (:native source-stage)})

      (seq filters)
      (assoc :filter (if (= 1 (count filters))
                       (first filters)
                       (into [:and {}] filters))))))

(defn mbql->native
  "Transpile an MBQL query into a native form suitable for a Pinot DB."
  [query]
  ;; Metabase 0.66 removed conversion back to legacy MBQL. Compile its MBQL 5 stage directly while
  ;; retaining the legacy input path for the supported 0.63-0.65 runtimes and focused unit tests.
  (let [query (if (= :mbql/query (:lib/type query))
                (mbql5-stage query)
                (assoc (:query query) :settings (:settings query)))]
    (binding [*query* query]
      (try
        (build-pinot-query query)
        (catch Throwable e
          (throw (ex-info (tru "Error generating Pinot query")
                          {:type         qp.error-type/driver
                           :source-query query}
                          e)))))))