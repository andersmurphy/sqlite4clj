(ns sqlite4clj.close-test
  "The close of a pool finalizes the statements that the driver prepared,
  closes each connection once, and throws when SQLite refuses a close."
  (:require
   [babashka.ffi :as ffi]
   [clojure.test :refer [deftest is testing use-fixtures]]
   [sqlite4clj.core :as d]
   [sqlite4clj.impl.api :as api]
   [sqlite4clj.test-common :refer [test-db test-db-path test-fixture]]))

(use-fixtures :each test-fixture)

(def ^:private SQLITE_BUSY 5)

(defn- handles [pool]
  (mapv (comp ffi/address :pdb) (:connections pool)))

(defn- observe-closes
  "Calls f with the native close wrapped. Returns what f returned or threw,
  and the handle address and result code of each close. With refuse-code, a
  close returns refuse-code and does not call the native close."
  ([f] (observe-closes nil f))
  ([refuse-code f]
   (let [closes (atom [])
         close  api/close
         result (with-redefs [api/close (fn [pdb]
                                          (let [code (or refuse-code (close pdb))]
                                            (swap! closes conj [(ffi/address pdb) code])
                                            code))]
                  (try (f) (catch Throwable t t)))]
     {:result result :closes @closes})))

(defn- fill!
  "Runs more distinct queries on db than its statement cache keeps (512)."
  [db]
  (dotimes [n 600]
    (d/q db [(str "SELECT " n)])))

(deftest file-db-closes-each-connection-once
  (let [{:keys [writer reader]} (test-db)]
    (d/q writer ["CREATE TABLE t (id INTEGER PRIMARY KEY)"])
    (run! #(d/q % ["SELECT id FROM t"]) (:connections reader))
    (is (= {:result nil
            :closes (mapv #(vector % 0) (into (handles reader) (handles writer)))}
           (observe-closes #(do ((:close reader)) ((:close writer))))))))

(deftest memory-db-closes-its-one-connection-once
  (let [{:keys [writer reader]} (d/init-db! ":memory:")]
    (d/q writer ["SELECT 1"])
    (testing "The close of :reader, the same pool, makes no call."
      (is (= {:result nil :closes [[(first (handles writer)) 0]]}
             (observe-closes #(do ((:close writer)) ((:close reader)))))))))

(deftest close-finalizes-the-statements-that-the-cache-evicted
  (let [{:keys [writer]} (d/init-db! ":memory:")]
    (fill! writer)
    (is (= {:result nil :closes [[(first (handles writer)) 0]]}
           (observe-closes (:close writer))))))

(deftest close-leaves-the-statements-of-a-virtual-table-to-sqlite
  (doseq [evict? [false true]]
    (testing (str "The cache " (if evict? "evicted" "keeps") " the statements on the FTS5 table.")
      (let [{:keys [writer]} (d/init-db! ":memory:")]
        (d/q writer ["CREATE VIRTUAL TABLE docs USING fts5(body)"])
        (when-not evict? (fill! writer))
        (d/q writer ["INSERT INTO docs (body) VALUES (?)" "close the pool"])
        (is (= ["close the pool"]
               (d/q writer ["SELECT body FROM docs WHERE docs MATCH ?" "pool"])))
        (when evict? (fill! writer))
        (is (= {:result nil :closes [[(first (handles writer)) 0]]}
               (observe-closes (:close writer))))))))

(deftest refused-close-throws-after-it-tried-every-connection
  (let [pool (d/init-pool! test-db-path {:pool-size 2
                                         :default-result-set-fn d/unwrap-result-set-fn})]
    (try
      (let [{:keys [result closes]} (observe-closes SQLITE_BUSY (:close pool))]
        (is (= (api/errstr SQLITE_BUSY) (:code (ex-data result))))
        (is (= 1 (count (Throwable/.getSuppressed result))))
        (is (= (mapv #(vector % SQLITE_BUSY) (handles pool)) closes)))
      (finally
        (is (= [0 0] (mapv (comp api/close :pdb) (:connections pool))))))))

(deftest close-error-of-two-connections-is-thrown-once
  (let [pool    (d/init-pool! test-db-path {:pool-size 2
                                            :default-result-set-fn d/unwrap-result-set-fn})
        failure (ex-info "close" {})]
    (try
      (let [result (with-redefs [api/close (fn [_] (throw failure))]
                     (try ((:close pool)) (catch Throwable t t)))]
        (is (identical? failure result))
        (is (= [] (vec (Throwable/.getSuppressed result)))))
      (finally
        (is (= [0 0] (mapv (comp api/close :pdb) (:connections pool))))))))
