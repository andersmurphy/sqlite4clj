(ns sqlite4clj.core
  "High level interface for using sqlite4clj including connection pool
  and prepared statement caching."
  (:require
   [sqlite4clj.impl.api :as api]
   [sqlite4clj.impl.functions :as funcs]
   [clojure.core.cache.wrapped :as cache])
  (:import
   (java.util.concurrent BlockingQueue LinkedBlockingQueue)))

(defn bind [stmt params]
  (reduce
    (fn [i param]
      (cond
        (integer? param) (api/bind-int    stmt i param)
        (double? param)  (api/bind-double stmt i param)
        (string? param)  (api/bind-text   stmt i param)
        (nil? param)     (api/bind-null   stmt i)
        :else            (api/bind-blob   stmt i param))
      (inc i))
    1 ;; starts at 1
    params))

(defn- cleanup!
  "Calls f to clean up after the failure t. When f throws, its throwable is
  added to t as a suppressed exception, so t stays the error that the caller
  gets. A throwable cannot suppress itself, so t itself is not added."
  [t f]
  (try
    (f)
    (catch Throwable cleanup-failure
      (when-not (identical? t cleanup-failure)
        (Throwable/.addSuppressed t cleanup-failure)))))

(defn prepare
  ([pdb sql]
   (let [stmt (api/prepare-v3 pdb sql)]
     (try
       (let [col-count (int #_{:clj-kondo/ignore [:type-mismatch]}
                         (api/column-count stmt))]
         (cond-> {:stmt stmt}
           (> col-count 0)
           (assoc :col-metadata
             (mapv (fn [c]
                     {:database (api/column-database-name stmt c)
                      :table    (api/column-table-name stmt c)
                      :origin   (api/column-origin-name stmt c)
                      :alias    (api/column-name stmt c)})
               (range 0 col-count)))))
       (catch Throwable t
         ;; No caller received stmt, so nothing else can finalize it.
         (cleanup! t #(api/finalize stmt))
         (throw t))))))

(defn prepare-cached [{:keys [pdb stmt-cache]} query]
  (let [sql    (first query)
        params (subvec query 1)
        {:keys [stmt] :as m}
        (cache/lookup-or-miss stmt-cache sql
          (fn [_] (prepare pdb sql)))]
    (bind stmt params)
    m))

(defmacro with-stmt-reset
  {:clj-kondo/lint-as 'clojure.core/with-open}
  [[stmt-binding stmt] & body]
  `(let [~stmt-binding ~stmt]
     (try
       ~@body
       (finally
         (api/reset ~stmt-binding)
         (api/clear-bindings ~stmt-binding)))))

(defn get-column-val [stmt n]
  (case (int #_{:clj-kondo/ignore [:type-mismatch]}
          (api/column-type stmt n))
    ;; See type codes here: https://sqlite.org/c3ref/c_blob.html
    1 (api/column-int    stmt n)
    2 (api/column-double stmt n)
    3 (api/column-text   stmt n)
    4 (api/column-blob   stmt n)
    5 nil))

(defn column [stmt n-cols]
  (case n-cols
    0 nil
    1 [(get-column-val stmt 0)]
    2 [(get-column-val stmt 0)
       (get-column-val stmt 1)]
    3 [(get-column-val stmt 0)
       (get-column-val stmt 1)
       (get-column-val stmt 2)]
    4 [(get-column-val stmt 0)
       (get-column-val stmt 1)
       (get-column-val stmt 2)
       (get-column-val stmt 3)]
    5 [(get-column-val stmt 0)
       (get-column-val stmt 1)
       (get-column-val stmt 2)
       (get-column-val stmt 3)
       (get-column-val stmt 4)]
    ;; After 5 params it's worth iterating
    (loop [n    0
           cols (transient [])]
      (if (>= n n-cols)
        (persistent! cols)
        (recur (inc n)
          (conj! cols (get-column-val stmt n)))))))

(defn- step-results
  "Steps stmt through result-set-fn. The caller resets or finalizes stmt."
  [conn stmt col-metadata query result-set-fn]
  (let [n-cols        (int
                        #_{:clj-kondo/ignore [:type-mismatch]}
                        (api/column-count stmt))
        result-set-fn (or result-set-fn (:default-result-set-fn conn))]
    (result-set-fn col-metadata
      (reify
        clojure.lang.IReduceInit
        (reduce [_ f init]
          (loop [ret init]
            (let [code (int
                         #_{:clj-kondo/ignore [:type-mismatch]}
                         (api/step stmt))]
              (case code
                100 (let [result (f ret (column stmt n-cols))]
                      (if (reduced? result)
                        @result
                        (recur result)))
                101 ret
                (throw (api/sqlite-ex-info (:pdb conn) code
                         {:sql    (first query)
                          :params (subvec query 1)}))))))))))

(defn- q* [conn query result-set-fn]
  ;; sqlite4clj uses -DSQLITE_THREADSAFE=2 which means sqlite4clj is
  ;; responsible for serializing access to database connections and prepared
  ;; prepared statements. SQLite will be safe to use in a multi-threaded
  ;; environment as long as no two threads attempt to use the same database
  ;; connection at the same time.

  ;; The reason for this is letting SQLite manage these locks is messy and
  ;; can lead to high tail latency (SQLITE_BUSY). So it's better for the
  ;; driver/application layer to handle it.

  ;; sqlite4clj manages connections through the pool. So most of the time
  ;; connections will only be handled by a single thread at a time.
  ;; The exception is when write/read transactions are being used in
  ;; creative async contexts. So this lock is here to prevent problems when
  ;; that happens. Outside of this usage it will not come into play/cause
  ;; contention.
  (locking conn
    (let [{:keys [stmt col-metadata]} (prepare-cached conn query)]
      (with-stmt-reset [stmt stmt]
        (step-results conn stmt col-metadata query result-set-fn)))))

(defn- q-init
  "Runs query on a connection that is not yet returned, with a statement that
  is finalized before this returns, also on failure. A cached statement stays
  open after its reset, and sqlite3_close refuses a connection that has an
  open statement. So a connection that fails to initialize could not close."
  [conn query result-set-fn]
  (let [{:keys [stmt col-metadata]} (prepare (:pdb conn) (first query))
        result (try
                 (bind stmt (subvec query 1))
                 (step-results conn stmt col-metadata query result-set-fn)
                 (catch Throwable t
                   ;; The result can repeat the last step error. SQLite
                   ;; releases the statement in all cases.
                   (cleanup! t #(api/finalize stmt))
                   (throw t)))]
    (api/finalize stmt)
    result))

(def default-pragma
  {:cache_size   15625
   :page_size    4096
   :journal_mode "WAL"
   :synchronous  "NORMAL"
   :temp_store   "MEMORY"
   :foreign_keys false
   ;; Because of WAL and a single writer at the application level
   ;; SQLITE_BUSY error should almost never happen, see:
   ;; https://sqlite.org/wal.html#sometimes_queries_return_sqlite_busy_in_wal_mode
   ;; However, they can happen if multiple process access the db
   :busy_timeout 5000
   ;; :optimize cannot be run on connection open when using application
   ;; function in indexes. As you will get a unknown function error.
   ;; https://sqlite.org/pragma.html#pragma_optimize
   ;; :optimize     0x10002
   })

(def ^:private limit-key->limit-id
  {:length              0
   :sql-length          1
   :column              2
   :expr-depth          3
   :compound-select     4
   :vdbe-op             5
   :function-arg        6
   :attached            7
   :like-pattern-length 8
   :variable-number     9
   :trigger-depth       10
   :worker-threads      11
   :parser-depth        12})

(defn- set-limits [{:keys [pdb] :as _conn} limits]
  (run! (fn [[k v]]
          (when-let [limit-id (limit-key->limit-id k)]
            (api/sqlite3-limit pdb limit-id (int v))))
    limits))

(def ^:private read-only-skipped-pragmas
  "Pragmas that can require a database header write when set. Converting the
  journal mode to WAL, or setting a page size on an empty database, writes the
  header, which fails on a connection opened with SQLITE_OPEN_READONLY.
  Read-only connections skip them; the remaining pragmas are
  connection-local and safe to set."
  #{:journal_mode :page_size})

(defn pragma->set-pragma-query
  ([pragma]
   (pragma->set-pragma-query pragma false))
  ([pragma read-only]
   (->> (merge default-pragma pragma)
        (remove (fn [[k _]]
                  (and read-only (contains? read-only-skipped-pragmas k))))
        (mapv (fn [[k v]] [(str "pragma " (name k) "=" v)])))))

(defn no-unwrap-result-set-fn
  [_col-metadata result-set]
  (let [result (into [] result-set)]
    (when (seq result) result)))

(defn qualified-keyword-result-set-fn [col-metadata result-set]
  (let [col-keys
        (mapv (fn [{:keys [table alias]}]
                (keyword table alias)) col-metadata)
        result (into []
                 (map (fn [col-vals]
                        (zipmap col-keys col-vals)))
                 result-set)]
    (when (seq result) result)))

(defn- close-unreturned!
  "Closes the connection pdb that no caller received. Its statements are
  finalized, so the close must succeed."
  [pdb]
  (let [code (api/close pdb)]
    (when-not (api/sqlite-ok? code)
      ;; A refused close leaves pdb open, so its message is still valid.
      (throw (api/sqlite-ex-info pdb code {})))))

(defn- unwind!
  "Closes each of pdbs after the failure t, and returns t. Every close is
  attempted. A close failure is added to t as a suppressed exception, so t
  stays the error that the caller gets."
  [t pdbs]
  (run! (fn [pdb] (cleanup! t #(close-unreturned! pdb))) pdbs)
  t)

(defn new-conn! [db-name {:keys [pragma read-only vfs default-result-set-fn
                                 limits]}]
  (let [flags (if read-only
                ;; SQLITE_OPEN_READONLY
                0x00000001
                ;; SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE
                (bit-or 0x00000002 0x00000004))
        *pdb  (api/open-v2 db-name flags vfs)]
    ;; The connection is ours until it is returned, so close it on failure.
    (try
      (let [statement-cache (cache/fifo-cache-factory {} :threshold 512)
            evicted-stmts   (atom [])
            conn            {:pdb                   *pdb
                             :stmt-cache            statement-cache
                             :evicted-stmts         evicted-stmts
                             :default-result-set-fn default-result-set-fn}]
        ;; The cache does not finalize the statement of a value that it
        ;; evicts, so the pool close must. Only an eviction changes the cache
        ;; and keeps its size.
        (add-watch statement-cache ::evictions
          (fn [_ _ old new]
            (when (and (not (identical? old new)) (= (count old) (count new)))
              (swap! evicted-stmts into
                (keep (fn [[sql v]] (when-not (contains? new sql) v)))
                old))))
        (set-limits conn limits)
        (->> (pragma->set-pragma-query pragma read-only)
          (run! #(q-init conn % default-result-set-fn)))
        conn)
      (catch Throwable t
        (throw (unwind! t [*pdb]))))))

(defn- close-conn!
  "Finalizes the statements that the driver prepared on conn, then closes it.
  The statements that a virtual table, for example FTS5, prepared are left to
  sqlite3_close, which finalizes them when it disconnects the table. A second
  finalize is a double free."
  [{:keys [pdb stmt-cache evicted-stmts]}]
  (run! api/finalize
    (keep (fn [v]
            ;; An unrealized delay has no statement, and a failed prepare
            ;; leaves a delay that throws.
            (when (or (not (delay? v)) (realized? v))
              (:stmt (try (force v) (catch Throwable _ nil)))))
      (concat (vals @stmt-cache) @evicted-stmts)))
  (let [code (api/close pdb)]
    (when-not (api/sqlite-ok? code)
      (throw (api/sqlite-ex-info pdb code {})))))

(defn- pool-close
  "Returns the :close function of a pool of conns. It closes each of conns,
  and throws the first failure with the later ones suppressed. Only the first
  call closes: init-db! gives the same pool as :writer and :reader for
  \":memory:\", and a second sqlite3_close of a closed handle is a use after
  free."
  [conns]
  (let [closed (atom false)]
    (fn []
      (when (compare-and-set! closed false true)
        (when-let [[t & more] (seq (into [] (keep #(try (close-conn! %) nil
                                                       (catch Throwable e e)))
                                         conns))]
          ;; A throwable cannot suppress itself.
          (run! #(when-not (identical? t %) (Throwable/.addSuppressed t %)) more)
          (throw t))))))

(defn init-pool!
  [db-name & [{:keys [pool-size]
               :or   {pool-size
                      (Runtime/.availableProcessors (Runtime/getRuntime))}
               :as   opts}]]
  (assert (integer? pool-size))
  (let [pool  (LinkedBlockingQueue/new ^int pool-size)
        ;; Eager, so that a failure can close the connections opened before it.
        conns (reduce
                (fn [conns _]
                  (conj conns
                    (try
                      (new-conn! db-name opts)
                      (catch Throwable t
                        ;; new-conn! has closed its own connection.
                        (throw (unwind! t (map :pdb conns)))))))
                [] (range pool-size))]
    (run! #(BlockingQueue/.add pool %) conns)
    {:conn-pool   pool
     :connections conns
     :close       (pool-close conns)}))

(defn unwrap-result-set-fn
  [col-metadata result-set]
  (let [result (if (= (count col-metadata) 1)
                 (into [] cat result-set)
                 (into [] result-set))]
    (when (seq result) result)))

(defn init-db!
  "A db consists of a read pool of size :pool-size and a write pool of size 1.
  The same pragma are set for both pools.

  When :read-only is true, every connection — the writer pool included —
  opens with SQLITE_OPEN_READONLY, so writes through any connection fail at
  the SQLite level. Read-only connections skip the :journal_mode and
  :page_size pragmas, which can require a database header write."
  [url & [{:keys [pool-size pragma writer-pragma read-only vfs
                  default-result-set-fn limits writer-limits]
           :or   {default-result-set-fn unwrap-result-set-fn
                  pool-size             (* 2 (Runtime/.availableProcessors
                                               (Runtime/getRuntime)))}}]]
  (assert (< 0 pool-size))
  (let [;; Only one write connection
        writer
        (init-pool! url
          {:pool-size             1
           :read-only             read-only
           :pragma                (merge pragma writer-pragma)
           :limits                (merge limits writer-limits)
           :vfs                   vfs
           :default-result-set-fn default-result-set-fn})
        ;; Pool of read connections
        reader (if (= ":memory:" url)
                 writer
                 (try
                   (init-pool! url
                     {:read-only             true
                      :pool-size             pool-size
                      :pragma                pragma
                      :limits                limits
                      :vfs                   vfs
                      :default-result-set-fn default-result-set-fn})
                   (catch Throwable t
                     ;; init-pool! has closed its own connections.
                     (throw (unwind! t (map :pdb (:connections writer)))))))]
    {:writer   writer
     :reader   reader
     ;; Prevents application function callback pointers from getting
     ;; garbage collected.
     :internal {:app-functions (atom {})}}))

(defmacro with-conn
  "Use the same connection for a series of queries (not a transaction) without
  returning it to the pool until the end. If passed a connection instead of db
  binds body with that connection."
  {:clj-kondo/lint-as 'clojure.core/with-open}
  [[tx db] & body]
  `(if-let  [conn-pool# (:conn-pool ~db)]
     (let [~tx (BlockingQueue/.take conn-pool#)]
       (try
         ~@body
         (finally
           (BlockingQueue/.offer conn-pool# ~tx))))
     (let [~tx ~db]
       (do ~@body))))

(defn q
  "Run a query against a db. Return nil when no results."
  [tx query &
   [{:keys [result-set-fn]}] ]
  (with-conn [conn tx]
    (q* conn query result-set-fn)))

(defn optimize-db
  "Use for running optimize on long lived connections. Should only be run
   on write connection. Uses 0x10002 flag to analyse all tables. This is
   optimal for fresh connections and or read/write connections having
   different query usage. It also means you only need to run optimize from
   the write connection and not all read connections."
  [db]
  (let [n-conn (count (:conn-pool db))]
    (loop [n 0]
      (q db ["pragma optimize=0x10002"])
      (if (> n-conn n) (recur (inc n)) n))))

(defn memory-used
  "Bytes currently allocated by SQLite globally in this process across all
  open connections. Returns 0 unless memstatus is enabled at startup with
  -Dsqlite4clj.memstatus=true."
  ^long []
  (api/memory-used))

(defn memory-highwater
  "High-water mark in bytes of SQLite's global allocator since process start
  (or since the last reset). Pass reset?=true to reset the high-water mark.
  Returns 0 unless memstatus is enabled at startup with
  -Dsqlite4clj.memstatus=true."
  (^long [] (api/memory-highwater 0))
  (^long [reset?] (api/memory-highwater (if reset? 1 0))))

(defmacro with-read-tx
  "Wrap series of queries in a read transaction."
  {:clj-kondo/lint-as 'clojure.core/with-open}
  [[tx db] & body]
  `(let [conn-pool# (:conn-pool ~db)
         ~tx        (BlockingQueue/.take conn-pool#)]
     (try
       (q ~tx ["BEGIN DEFERRED"])
       ~@(butlast body)
       (let [r# ~(last body)]
         (q ~tx ["COMMIT"])
         r#)
       (catch Throwable t#
         ;; Handles non SQLITE errors crashing a transaction
         (q ~tx ["ROLLBACK"])
         (throw t#))
       (finally
         (BlockingQueue/.offer conn-pool# ~tx)))))

(defmacro with-write-tx
  "Wrap series of queries in a write transaction."
  {:clj-kondo/lint-as 'clojure.core/with-open}
  [[tx db] & body]
  `(let [conn-pool# (:conn-pool ~db)
         ~tx        (BlockingQueue/.take conn-pool#)]
     (try
       (q ~tx ["BEGIN IMMEDIATE"])
       ~@(butlast body)
       (let [r# ~(last body)]
         (q ~tx ["COMMIT"])
         r#)
       (catch Throwable t#
         ;; Handles non SQLITE errors crashing a transaction
         (q ~tx ["ROLLBACK"])
         (throw t#))
       (finally
         (BlockingQueue/.offer conn-pool# ~tx)))))

;; WAL + single writer enforced at the application layer means you don't need
;; to handle SQLITE_BUSY or SQLITE_LOCKED.

(defn create-function
  "register a user-defined function with sqlite on all connections.

   parameters:
   - db: database from init-db!
   - name: string function name
   - f-or-var: either a function or a var that points to a function.
   - opts: a map of options that can include:

     the sqlite function flags (see https://www.sqlite.org/c3ref/c_deterministic.html)
     - :deterministic? (boolean)
     - :direct-only? (boolean)
     - :innocuous? (boolean)
     - :sub-type? (boolean)
     - :result-sub-type? (boolean)
     - :self-order1? (boolean)

     other options:
     - :arity (int): the number of arguments the function takes.

  by default the function/var will be analyzed and the arity will be inferred.
  if the function has multiple arities then all will be registered with sqlite.
  you can specify the arity explicitly with the `:arity` option."
  [db name f-or-var & {:as opts}]
  (funcs/create-function db name f-or-var opts))

(defn remove-function
  "unregister a user-defined function from sqlite on all connections.
  if an arity is not provided, it will unregister all arities for the function."
  ([db name]
   (funcs/remove-function db name))
  ([db name arity]
   (funcs/remove-function db name arity)))
