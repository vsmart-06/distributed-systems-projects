"""Spark Structured Streaming version of a RainStorm job, for the RainStorm vs Spark comparison.

Takes exactly the same arguments, in the same order, as RainStorm, and runs the same operator
executables on the same input:

  spark-submit spark_job.py <Nstages> <Mtasks_per_stage> \
      <op1_exe> <op1_args> ... <opN_exe> <opN_args> \
      <input_src_file> <dest_dir> \
      <exactly_once:true|false> <autoscale_enabled:true|false> \
      <INPUT_RATE> [<LW> <HW>]

  op_exe             path to an operator executable (e.g. operators/executables/identity)
  op_args            the operator's arguments as ONE string ("" for none), split shell-style:
                     quotes keep spaces together, e.g. "'CS425 is good'" is one argument
  input_src_file     local file on this VM (VM1), streamed as "linenumber\\tline" tuples
  dest_dir           HDFS directory for the final stage's output (deleted and recreated each run)
  exactly_once       true:  Spark's checkpoint (offsets/commits) goes to HDFS, replicated 3 ways,
                            like RainStorm logging to DKVS
                     false: the checkpoint goes to VM1's local disk, so Spark doesn't pay for
                            durable, replicated progress tracking
  autoscale_enabled  must be false: Spark has no per-stage, watermark-based autoscaling
  INPUT_RATE         source rate in lines/sec; < 0 means uncapped
  LW, HW             accepted for command-line compatibility with RainStorm, and ignored

The cluster comes from spark.master in ~/spark/conf/spark-defaults.conf (written by
spark_cluster.sh install), so no --master flag is needed.

How it maps onto RainStorm:
  Source  -> a thread in this driver reads input_src_file and serves the tuples over a local socket
             at INPUT_RATE; Spark's socket source reads from it.
  Stage i -> hash-partition the tuples on key into exactly Mtasks_per_stage partitions (one Spark
             task each, sha1(key) mod M), then each task pipes its tuples through op_i's executable
             (run_operator: start the operator, write the tuples to its stdin, read its stdout to
             EOF, dropping the empty end-of-input marker lines).
  Output  -> each micro-batch's final-stage tuples go to <dest_dir>/batch=<id> in HDFS.
  Leader  -> Spark's driver and Master (scheduling, partitioning, failure handling).

The job stops itself once every line sent by the source has been processed, then prints a SUMMARY
line with input rows, output rows, seconds, and output rows/sec.
"""

import hashlib
import os
import shlex
import socket
import subprocess
import sys
import threading
import time

from pyspark import SparkFiles
from pyspark.sql import SparkSession


def sha1_int(key):
    """Key -> partition hash: the SHA-1 digest read as a big-endian integer. partitionBy takes this
    mod Mtasks_per_stage, so a key goes to task sha1(key) mod M (the same function RainStorm uses)."""
    return int.from_bytes(hashlib.sha1(key.encode()).digest(), "big")


def run_operator(tuples, exe_name, args):
    """Runs on an executor, once per task: pipes this task's tuples through the operator.

    Starts the operator, writes each "key\\tvalue" tuple to its stdin (from a separate thread, so
    reading and writing can't block each other), and yields every non-empty stdout line; empty lines
    are the operator's end-of-input markers. A missing operator or a non-zero exit fails the task.
    """
    path = SparkFiles.get(exe_name)  # where addFile put the operator on this executor
    os.chmod(path, 0o755)            # shipped files may lose the executable bit
    proc = subprocess.Popen([path, *args], stdin=subprocess.PIPE, stdout=subprocess.PIPE)

    def feed():
        try:
            for t in tuples:
                proc.stdin.write(t.encode("utf-8", "surrogateescape") + b"\n")
        except BrokenPipeError:  # the operator died; its exit code is checked below
            pass
        finally:
            try:
                proc.stdin.close()  # EOF: tells the operator there is no more input
            except BrokenPipeError:
                pass

    writer = threading.Thread(target=feed, daemon=True)
    writer.start()
    for line in proc.stdout:
        line = line.rstrip(b"\n")
        if line:
            yield line.decode("utf-8", "surrogateescape")
    writer.join()
    if proc.wait() != 0:
        raise RuntimeError(f"operator {exe_name} exited with code {proc.returncode}")


def parse_bool(s):
    if s not in ("true", "false"):
        raise ValueError
    return s == "true"


def parse_args(argv):
    usage = ("usage: spark_job.py <Nstages> <Mtasks_per_stage> <op1_exe> <op1_args> ... "
             "<input_src_file> <dest_dir> <exactly_once:true|false> "
             "<autoscale_enabled:true|false> <INPUT_RATE> [<LW> <HW>]")
    try:
        n_stages, m_tasks = int(argv[0]), int(argv[1])
        # Shell-style split, so quotes keep spaces together: "'CS425 is good' x" -> ["CS425 is good", "x"]
        ops = [(argv[2 + 2 * i], shlex.split(argv[3 + 2 * i])) for i in range(n_stages)]
        rest = argv[2 + 2 * n_stages:]
        if len(rest) not in (5, 7):  # LW and HW are optional, as in RainStorm
            raise ValueError
        input_file, dest = rest[0], rest[1]
        exactly_once, autoscale = parse_bool(rest[2]), parse_bool(rest[3])
        rate = float(rest[4])
    except (ValueError, IndexError):
        sys.exit(usage)
    if autoscale:
        sys.exit("autoscale_enabled=true is not supported in Spark (no per-stage autoscaling)")
    return n_stages, m_tasks, ops, input_file, dest, exactly_once, rate


class Source(threading.Thread):
    """Serves input_file as "linenumber\\tline\\n" tuples on a local port, at `rate` lines/sec.

    Spark's socket source is a TCP client, so this is the server. After sending the whole file it
    keeps the connection open (closing it would make Spark treat the stream as failed).
    """

    def __init__(self, input_file, rate):
        super().__init__(daemon=True)
        self.input_file, self.rate = input_file, rate
        self.server = socket.create_server(("localhost", 0))  # port 0: let the OS pick a free port
        self.port = self.server.getsockname()[1]
        self.sent = 0
        self.start_time = None  # when the first line is sent (epoch seconds)
        self.done = threading.Event()

    def run(self):
        conn, _ = self.server.accept()
        start = self.start_time = time.time()
        with open(self.input_file, "rb") as f:
            for i, line in enumerate(f, start=1):
                if self.rate > 0:
                    # Line i is due at start + i/rate; sleep until then to hold INPUT_RATE.
                    delay = start + i / self.rate - time.time()
                    if delay > 0:
                        time.sleep(delay)
                conn.sendall(b"%d\t%s\n" % (i, line.rstrip(b"\n")))
                self.sent = i
        print(f"SOURCE sent {self.sent} lines in {time.time() - start:.2f}s", flush=True)
        self.done.set()
        self._conn = conn  # keep a reference so the connection stays open


def main():
    n_stages, m_tasks, ops, input_file, dest, exactly_once, rate = parse_args(sys.argv[1:])

    spark = SparkSession.builder.appName(f"spark_job[{n_stages}x{m_tasks}]").getOrCreate()
    sc = spark.sparkContext

    # Ship each operator executable to every executor (run_operator finds it with SparkFiles.get).
    for exe, _ in ops:
        sc.addFile(os.path.abspath(exe))
    stages = [(os.path.basename(exe), args) for exe, args in ops]

    # Resolve dest to a full URI (hdfs:///out/x or /out/x -> hdfs://<namenode>:9000/out/x).
    hadoop_conf = sc._jsc.hadoopConfiguration()
    dest_path = sc._jvm.org.apache.hadoop.fs.Path(dest)
    dest = dest_path.getFileSystem(hadoop_conf).makeQualified(dest_path).toString()

    # exactly_once=true: durable checkpoint in HDFS (replicated). false: VM1's local disk. Our stages
    # are stateless, so only the driver (on VM1) writes the checkpoint and a local path works.
    if exactly_once:
        checkpoint = dest.rstrip("/") + "_checkpoint"
    else:
        checkpoint = "file:///tmp/spark_job_checkpoints/" + dest.rstrip("/").rsplit("/", 1)[-1]

    # Fresh output and checkpoint on every run (a socket source can't resume an old checkpoint).
    for path in (dest, checkpoint):
        p = sc._jvm.org.apache.hadoop.fs.Path(path)
        p.getFileSystem(hadoop_conf).delete(p, True)

    source = Source(input_file, rate)
    source.start()

    lines = (spark.readStream.format("socket")
             .option("host", "localhost").option("port", source.port).load())

    output_rows = sc.accumulator(0)

    def run_batch(batch_df, batch_id):
        tuples = batch_df.rdd.map(lambda r: r.value)  # "key\tvalue" strings
        for exe_name, args in stages:
            tuples = (tuples
                      .map(lambda t: (t.split("\t", 1)[0], t))           # (key, tuple)
                      .partitionBy(m_tasks, sha1_int)                     # M tasks, by key
                      .values()
                      # run the operator; default args bind this stage's values to the lambda
                      .mapPartitions(lambda it, n=exe_name, a=args: run_operator(it, n, a)))

        def count(t):
            output_rows.add(1)
            return (t,)

        before = output_rows.value
        batch_dir = f"{dest}/batch={batch_id}"
        (spark.createDataFrame(tuples.map(count), "value string")
         .write.mode("overwrite").text(batch_dir))
        if output_rows.value == before:  # no output (e.g. the batch Spark runs before any input)
            p = sc._jvm.org.apache.hadoop.fs.Path(batch_dir)
            p.getFileSystem(hadoop_conf).delete(p, True)

    query = (lines.writeStream.foreachBatch(run_batch)
             .option("checkpointLocation", checkpoint).start())

    # Stop once every line the source sent has been processed.
    batches = {}
    while query.isActive:
        time.sleep(0.5)
        for prog in query.recentProgress:
            if prog["numInputRows"] > 0:
                batches[prog["batchId"]] = prog
        if source.done.is_set() and sum(b["numInputRows"] for b in batches.values()) >= source.sent:
            query.stop()

    if query.exception() is not None:
        print(f"FAILED: {query.exception()}", flush=True)
        spark.stop()
        sys.exit(1)

    if batches:
        # From the source sending its first line to the end of the last batch (both on VM1's
        # clock), so input that queued while Spark was still starting up is counted too.
        last = batches[max(batches)]
        t1 = (sc._jvm.java.time.Instant.parse(last["timestamp"]).toEpochMilli()
              + last["durationMs"]["triggerExecution"]) / 1000
        secs = t1 - source.start_time
        print(f"SUMMARY stages={n_stages} tasks_per_stage={m_tasks} exactly_once={str(exactly_once).lower()} "
              f"batches={len(batches)} "
              f"input_rows={sum(b['numInputRows'] for b in batches.values())} "
              f"output_rows={output_rows.value} seconds={secs:.2f} "
              f"output_rows_per_sec={output_rows.value / secs:.1f}", flush=True)
    spark.stop()


if __name__ == "__main__":
    main()
