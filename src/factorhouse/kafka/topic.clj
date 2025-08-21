(ns factorhouse.kafka.topic
  (:require [factorhouse.test.data :as data]))

;; Technical Challenge! Implement this function.

(defn sizes [topics]
  "Transform raw topic information into a more useable sizes shape"
  (->> topics
       (mapcat (fn [[broker dirs]]
                 (mapcat (fn [[dir replica-info]]
                           (map (fn [[partition-key partition-data]]
                                  (merge partition-key
                                         partition-data
                                         {:broker broker :dir dir}))
                                (:replica-infos replica-info)))
                         dirs)))
       (sort-by (juxt :broker :topic :partition))))

;; Extension Challenge! Implement these functions.

(defn calculate-total-size [items]
  "Calculate total size from a collection of items"
  (reduce + (map :size items)))

(defn make-node
  ([id name size] {:id id :name name :size size})
  ([id name size parent] {:id id :name name :size size :parent parent}))

(defn partition-nodes [topic-id partitions]
  "Create partition nodes for a topic"
  (->> partitions
       (map (fn [{:keys [partition size]}]
              (make-node (str topic-id "." partition) partition size topic-id)))))

(defn summed-partition-nodes [topic-id partitions]
  "Create partition nodes for a topic grouping and summing duplicate partitions"
  (->> partitions
       (group-by :partition)
       (map (fn [[partition records]]
              (let [total-size (reduce + (map :size records))]
                (make-node (str topic-id "." partition) partition total-size topic-id))))
       (sort-by :name)))

(defn topic-with-partitions [topic-idx [topic partitions]]
  "Create top level topic node and underlying partition nodes"
  (let [topic-id (str topic-idx)
        topic-node (make-node topic-id topic (calculate-total-size partitions))]
    (cons topic-node (summed-partition-nodes topic-id partitions))))

(defn broker->topic-with-partitions [broker-id topic-idx [topic partitions]]
  "Create top level topic node and underlying partition nodes using broker id as a parent"
  (let [topic-id (str broker-id "." topic-idx)
        topic-node (make-node topic-id topic (calculate-total-size partitions) broker-id)]
    (cons topic-node (partition-nodes topic-id partitions))))

(defn broker-with-topics [broker-idx [broker broker-data]]
  "Create top level broker node and underlying topic and partition nodes"
  (let [broker-id (str broker-idx)
        broker-node (make-node broker-id broker (calculate-total-size broker-data))
        topic-data (->> broker-data
                        (group-by :topic)
                        (mapcat (partial broker->topic-with-partitions broker-id) (range)))]
    (cons broker-node topic-data)))

(defn categories-logical
  "Transform topic sizes into categorised logical view"
  [sizes]
  (->> sizes
       (group-by :topic)
       (mapcat topic-with-partitions (range))
       vec))

(defn categories-physical [sizes]
  "Transform topic sizes into categorised physical view"
  (->> sizes
       (group-by :broker)
       (mapcat broker-with-topics (range))
       vec))

(comment
  (categories-logical data/sizes)
  (categories-physical data/sizes))
