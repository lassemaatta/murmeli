(defproject com.github.lassemaatta/murmeli "0.1.1-SNAPSHOT"
  :description "A simple clojure wrapper for the MongoDB Java driver"
  :url "https://github.com/lassemaatta/murmeli"
  :license {:name "European Union Public Licence v. 1.2"
            :url  "https://joinup.ec.europa.eu/collection/eupl/eupl-text-eupl-12"}
  :dependencies [[org.clojure/clojure "1.12.8"]
                 [org.clojure/tools.logging "1.3.2"]
                 [org.mongodb/mongodb-driver-sync "5.17.0"]
                 [prismatic/schema "1.4.2"]]
  :target-path "target/%s"
  :deploy-repositories [["clojars"  {:url           "https://clojars.org/repo"
                                     :sign-releases false
                                     :username      :env/clojars_username
                                     :password      :env/clojars_password}]]
  :profiles {:dev           {:dependencies   [;; Testcontainers for mongodb
                                              [org.testcontainers/testcontainers "2.0.5"]
                                              [clj-test-containers "0.7.4"]
                                              [org.testcontainers/mongodb "1.21.4"]
                                              ;; Generative testing with spec
                                              [org.clojure/test.check "1.1.3"]
                                              ;; Matcher for tests
                                              [nubank/matcher-combinators "3.11.1"]
                                              ;; Logging
                                              [org.slf4j/slf4j-api "2.0.20"]
                                              [ch.qos.logback/logback-classic "1.6.10"]]
                             :plugins        [[lein-eftest "0.6.0"]]
                             :eftest         {:multithread? true}
                             :resource-paths ["test-resources"]
                             :jvm-opts       ["-Dclojure.tools.logging.factory=clojure.tools.logging.impl/slf4j-factory"]}
             :repl          {:jvm-opts ["-Dmurmeli.repl=true"]}
             :gen-doc-tests {:test-paths   ^:replace ["target/test-doc-blocks/test"]
                             :dependencies [[com.github.lread/test-doc-blocks "1.2.22"]]}}
  :aliases  {"run-doc-tests" ^{:doc "Generate, then run, tests from doc code blocks"}
             ["with-profile" "+gen-doc-tests" "do"
              ["run" "-m" "lread.test-doc-blocks" "gen-tests" "--platform" "clj" "README.md"]
              ["test"]]})
