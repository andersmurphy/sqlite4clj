(ns sqlite4clj.failed-init-test
  "A failed open, connection, pool or db construction closes every native
  handle that it opened, and its caller gets the error that caused it."
  (:require
   [babashka.ffi :as ffi]
   [clojure.java.io :as io]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [sqlite4clj.core :as d]
   [sqlite4clj.impl.api :as api])
  (:import
   [java.io File]
   [java.nio.file Files]
   [java.nio.file.attribute FileAttribute]
   [java.util.concurrent BlockingQueue]))

(def ^:private SQLITE_OPEN_READONLY 0x00000001)
(def ^:private SQLITE_OPEN_READWRITE_CREATE 0x00000006)
(def ^:private SQLITE_NOMEM 7)

(def ^:dynamic ^:private *dir* nil)

(defn- temp-dir-fixture [f]
  (let [dir (.toFile (Files/createTempDirectory "sqlite4clj-failed-init"
                                                (make-array FileAttribute 0)))]
    (try
      (binding [*dir* dir]
        (f))
      (finally
        (run! File/.delete (reverse (file-seq dir)))))))

(use-fixtures :each temp-dir-fixture)

(defn- path [name]
  (str (io/file *dir* name)))

(defn- observe
  "Calls f with the real native open, prepare, finalize and close wrapped.
  Returns what f returned or threw, with the address of each opened handle and
  prepared statement, the address of each finalized statement, and the address
  and result code of each close.

  Options:
  - :open-flags replaces the flags of each open.
  - :fail-at [n t] throws t in place of the first prepare on the nth opened
    connection, after that open succeeded.
  - :on-finalize is called with the result code of each finalize, after the
    real finalize.
  - :on-close is called with the address of each closed handle and the
    addresses of the opened handles, after the real close."
  ([f] (observe {} f))
  ([{:keys [open-flags fail-at on-finalize on-close]} f]
   (let [opens      (atom [])
         prepared   (atom [])
         finalized  (atom [])
         closes     (atom [])
         open-v2    api/open-v2
         prepare-v3 api/prepare-v3
         finalize   api/finalize
         close      api/close
         result
         (with-redefs
          [api/open-v2    (fn [filename flags vfs]
                            (let [pdb (open-v2 filename (or open-flags flags) vfs)]
                              (swap! opens conj (ffi/address pdb))
                              pdb))
           api/prepare-v3 (fn [pdb sql]
                            (let [[n t] fail-at]
                              (when (= n (count @opens))
                                (throw t)))
                            (let [stmt (prepare-v3 pdb sql)]
                              (swap! prepared conj (ffi/address stmt))
                              stmt))
           api/finalize   (fn [stmt]
                            (swap! finalized conj (ffi/address stmt))
                            (let [code (finalize stmt)]
                              (when on-finalize
                                (on-finalize code))
                              code))
           api/close      (fn [pdb]
                            (let [code (close pdb)]
                              (swap! closes conj [(ffi/address pdb) code])
                              (when on-close
                                (on-close (ffi/address pdb) @opens))
                              code))]
           (try
             (f)
             (catch Throwable t t)))]
     {:result    result
      :opens     @opens
      :prepared  @prepared
      :finalized @finalized
      :closes    @closes})))

(defn- closed-once-ok?
  "True when each of the distinct handles opens closed once with SQLITE_OK,
  and no other close happened."
  [opens closes]
  (and (apply distinct? opens)
       (= (frequencies (map (fn [address] [address 0]) opens))
          (frequencies closes))))

(defn- exec! [pdb sql]
  (let [stmt (api/prepare-v3 pdb sql)]
    (try
      (api/step stmt)
      (finally
        (api/finalize stmt)))))

(defn- close-pool!
  "Finalizes the cached statements of each connection of pool, then closes the
  connection. Returns the result codes of the closes. Depending on the
  core.cache version, a cache entry is the prepared statement map or a delay
  of it."
  [pool]
  (mapv (fn [{:keys [pdb stmt-cache]}]
          (run! (comp api/finalize :stmt force) (vals @stmt-cache))
          (api/close pdb))
        (:connections pool)))

(deftest failed-open-closes-the-handle-that-sqlite-allocated
  (let [filename        (path "missing/directory/test.db")
        cleanup-failure (ex-info "cleanup" {})
        {:keys [result opens closes]}
        (observe {:on-close (fn [_ _] (throw cleanup-failure))}
                 #(api/open-v2 filename SQLITE_OPEN_READWRITE_CREATE nil))]
    (is (= {:filename filename
            :code     "unable to open database file"
            :message  "unable to open database file"}
           (ex-data result)))
    (testing "the open returned no handle, and closed the handle it got once"
      (is (= [] opens))
      (is (= 1 (count closes)))
      (is (not (zero? (first (first closes)))))
      (is (= 0 (second (first closes)))))
    (testing "a close that throws does not replace the open error"
      (is (= [cleanup-failure] (vec (Throwable/.getSuppressed result)))))
    (testing "a close that throws the error of a failed diagnostic itself"
      (let [diagnostic-failure (ex-info "diagnostic" {})
            {:keys [result closes]}
            (observe {:on-close (fn [_ _] (throw diagnostic-failure))}
                     #(with-redefs [api/sqlite-ex-info (fn [& _] (throw diagnostic-failure))]
                        (api/open-v2 filename SQLITE_OPEN_READWRITE_CREATE nil)))]
        (is (identical? diagnostic-failure result))
        (is (= [] (vec (Throwable/.getSuppressed result))))
        (is (= [0] (mapv second closes)))))))

(deftest failed-open-without-a-handle-uses-the-result-code
  (let [calls (atom [])
        ex    (with-redefs [api/errmsg (fn [pdb] (swap! calls conj [:errmsg pdb]) "")
                            api/close  (fn [pdb] (swap! calls conj [:close pdb]) 0)]
                (#'api/open-ex-info ffi/null SQLITE_NOMEM "test.db"))]
    (is (= "SQLite error: out of memory\nout of memory" (ex-message ex)))
    (is (= {:filename "test.db" :code "out of memory" :message "out of memory"}
           (ex-data ex)))
    (is (= [] @calls))))

(deftest connection-that-fails-to-initialize-is-closed
  (testing "A file that is not a database fails on the first pragma."
    (let [filename (path "text.db")
          _        (spit filename "This is not a SQLite database.\n")
          {:keys [result opens closes]}
          (observe #(d/new-conn! filename
                                 {:default-result-set-fn d/unwrap-result-set-fn}))]
      (is (= {:sql     "pragma cache_size=15625"
              :code    "file is not a database"
              :message "file is not a database"}
             (ex-data result)))
      (is (= 1 (count opens)))
      (is (closed-once-ok? opens closes))))

  (testing "A read-only open fails to set the WAL journal mode after earlier
            pragmas prepared statements, and the finalize after the failed
            step throws."
    (let [filename        (path "delete-journal.db")
          seed            (api/open-v2 filename SQLITE_OPEN_READWRITE_CREATE nil)
          cleanup-failure (ex-info "cleanup" {})]
      (exec! seed "CREATE TABLE seed (id INTEGER PRIMARY KEY)")
      (is (= 0 (api/close seed)))
      (let [{:keys [result opens prepared finalized closes]}
            (observe {:open-flags  SQLITE_OPEN_READONLY
                      :on-finalize (fn [code]
                                     (when-not (zero? code)
                                       (throw cleanup-failure)))}
                     #(d/new-conn! filename
                                   {:default-result-set-fn d/unwrap-result-set-fn}))]
        (is (= {:sql     "pragma journal_mode=WAL"
                :params  []
                :code    "attempt to write a readonly database"
                :message "attempt to write a readonly database"}
               (ex-data result)))
        (is (= [cleanup-failure] (vec (Throwable/.getSuppressed result))))
        (is (< 1 (count prepared)))
        (is (= prepared finalized))
        (is (= 1 (count opens)))
        (is (closed-once-ok? opens closes)))))

  (testing "A failure to read the column metadata of a pragma statement, with a
            finalize that throws."
    (let [injected        (ex-info "injected" {})
          cleanup-failure (ex-info "cleanup" {})
          {:keys [result opens prepared finalized closes]}
          (observe {:on-finalize (fn [_] (throw cleanup-failure))}
                   #(with-redefs [api/column-count (fn [_] (throw injected))]
                      (d/new-conn! (path "metadata.db")
                                   {:default-result-set-fn d/unwrap-result-set-fn})))]
      (is (identical? injected result))
      (is (= [cleanup-failure] (vec (Throwable/.getSuppressed result))))
      (is (= 1 (count prepared)))
      (is (= prepared finalized))
      (is (closed-once-ok? opens closes)))))

(deftest pool-that-fails-closes-every-connection-it-opened
  (testing "The third connection of a pool fails."
    (let [injected (ex-info "injected" {})
          {:keys [result opens closes]}
          (observe {:fail-at [3 injected]}
                   #(d/init-pool! (path "pool.db")
                                  {:pool-size 3 :default-result-set-fn d/unwrap-result-set-fn}))]
      (is (identical? injected result))
      (is (= 3 (count opens)))
      (is (closed-once-ok? opens closes))))

  (testing "The second reader of a db fails after the writer and one reader."
    (let [injected (ex-info "injected" {})
          {:keys [result opens closes]}
          (observe {:fail-at [3 injected]}
                   #(d/init-db! (path "db.db") {:pool-size 2}))]
      (is (identical? injected result))
      (is (= 3 (count opens)))
      (is (closed-once-ok? opens closes))))

  (testing "A failed close does not replace the error or stop other closes,
            also when it throws the error itself."
    (let [injected        (ex-info "injected" {})
          cleanup-failure (ex-info "cleanup" {})
          {:keys [result opens closes]}
          (observe {:fail-at  [3 injected]
                    :on-close (fn [address [first-open second-open]]
                                (condp = address
                                  first-open  (throw cleanup-failure)
                                  second-open (throw injected)
                                  nil))}
                   #(d/init-pool! (path "cleanup.db")
                                  {:pool-size 3 :default-result-set-fn d/unwrap-result-set-fn}))]
      (is (identical? injected result))
      (is (= [cleanup-failure] (vec (Throwable/.getSuppressed result))))
      (is (= 3 (count opens)))
      (is (closed-once-ok? opens closes)))))

(deftest successful-dbs-are-unchanged
  (testing "A file db has a writer pool and a separate read-only reader pool."
    (let [db (d/init-db! (path "file.db") {:pool-size 2})]
      (try
        (is (= [1] (d/q (:writer db) ["SELECT 1"])))
        (is (= [2] (d/q (:reader db) ["SELECT 2"])))
        (is (not (identical? (:writer db) (:reader db))))
        (is (= [1 2] (mapv (comp count :connections) [(:writer db) (:reader db)])))
        (is (= [1 2] (mapv (comp BlockingQueue/.size :conn-pool) [(:writer db) (:reader db)])))
        (is (= ["wal"] (d/q (:writer db) ["pragma journal_mode"])))
        (is (thrown-with-msg? clojure.lang.ExceptionInfo #"readonly database"
                              (d/q (:reader db) ["CREATE TABLE t (id INTEGER)"])))
        (finally
          (is (= [0 0 0] (into (close-pool! (:writer db))
                               (close-pool! (:reader db)))))))))

  (testing "An in-memory db shares one connection between writer and reader."
    (let [db (d/init-db! ":memory:" {:pool-size 2})]
      (try
        (is (= [1] (d/q (:reader db) ["SELECT 1"])))
        (is (identical? (:writer db) (:reader db)))
        (is (= 1 (count (:connections (:writer db)))))
        (finally
          (is (= [0] (close-pool! (:writer db)))))))))
