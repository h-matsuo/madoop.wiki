## ジョブの設定

### `class Job` ( [doc](https://hadoop.apache.org/docs/stable3/api/org/apache/hadoop/mapreduce/Job.html) / [src](https://github.com/apache/hadoop-mapreduce/blob/trunk/src/java/org/apache/hadoop/mapreduce/Job.java) )

- `extends JobContextImpl implements JobContext`
- ジョブの設定，登録，実行制御，状況の問い合わせなどが行える
- ジョブの登録後に `setX()`（初期化系のメソッド）を実行すると例外が発生
- 主要な初期化系のメソッドは下記を参照
    - [Hadoop Java API # 初期化メソッド](http://www.ne.jp/asahi/hishidama/home/tech/apache/hadoop/java.html#h_Job_setup)
- `submit()` や `waitForCompletion(boolean)` でジョブを登録・実行する


## 入力データの管理


### `abstract class InputFormat<K,V>` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/InputFormat.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/InputFormat.java) )

- ジョブへの入力データの仕様を定義する
- `getSplits(JobContext)` で `List<InputSplit>` が得られる
    - 各 `InputSplit` が `Mapper` への入力となる
    - これは**論理的な分割**であり，実際にはインデックスやバイトサイズなどのみが保持される
- `createRecordReader(InputSplit,TaskAttemptContext)` で `InputSplit` に対する `RecordReader<K,V>` が得られる
    - `RecordReader` は `InputSplit` を key/value ペアに分割する
    - 分割された key/value ペアは `Mapper` へ渡される


#### `abstract class FileInputFormat<K,V>` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/lib/input/FileInputFormat.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/lib/input/FileInputFormat.java) )

- `extends InputFormat<K,V>`
- ファイルを入力データとする場合に用いる
- `addInputPath(Job,Path)` で入力ファイルへのパスを指定
- `isSplitable(JobContext,Path)` でファイルを分割してよいかどうかを管理
    - `true` を返せば，適切なサイズに分割され `InputSplit` として格納される
        - 分割サイズも `setMinInputSplitSize`, `setMaxInputSplitSize` でコントロール可能
    - `false` を返せば，ファイル内容全体が `InputSplit` となる


#### `class TextInputFormat` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/lib/input/TextInputFormat.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/lib/input/TextInputFormat.java) )

- `extends FileInputFormat<LongWritable,Text>`
- プレインテキストファイルを入力データとする場合に用いる
    - ファイルは行単位で分割される
    - key はファイル内での位置（オフセット），value はその行のテキスト
- `createRecordReader(InputSplit,TaskAttemptContext)` は `LineRecordReader` を返す
    - EOL のデリミタとして CR/LF をセットしたもの
    - これにより各行が value として生成されるようになる


### `abstract class InputSplit` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/InputSplit.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/InputSplit.java) )

- 入力データ `InputFormat` を論理的に分割したもの
- 各 Mapper のタスクで処理される
- `InputFormat.getSplits()` で生成され，`InputFormat.createRecordReader()` に渡される
- `getLength()` でデータサイズを取得したり，`getLocations()` / `getLocationInfo()` で実データの格納先の情報を取得したりできる


#### `class FileSplit` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/lib/input/FileSplit.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/lib/input/FileSplit.java) )

- `extends InputSplit implements Writable`
- 内部的に次の値を持つ
    - `file`: ファイル名（パス）
    - `start`: 元ファイルからのオフセット
    - `length`: 処理するバイト数
    - `hosts`: ブロックを保持しているホストのリスト


### `abstract class RecordReader<KEYIN,VALUEIN>` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/RecordReader.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/RecordReader.java) )

- `implements Closeable`
- `InputSplit` を読み，Mapper で処理する key/value ペアを生成する
    1.  `initialize(InputSplit,TaskAttemptContext)` が呼ばれ初期化処理が実行される
    1. `boolean nextKeyValue()` が実行され，`InputSplit` を読んで次に処理すべき key/value ペアを生成する
        - `true` が返れば key/value ペアが生成されたことを示す
    1. `KEYIN getCurrentKey()`, `VALUEIN getCurrentValue()` で key/value ペアを取得する
    1. `close()` で `RecordReader` を閉じる


#### `class LineRecordReader` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/lib/input/LineRecordReader.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/lib/input/LineRecordReader.java) )

- `extends RecordReader<LongWritable,Text>`
- テキストファイルの `InputSplit` を読み，ファイルでのオフセットを key，その行のテキストを value とするような key/value ペアを生成する


## Mapper / Reducer

### `class Mapper<KEYIN,VALUEIN,KEYOUT,VALUEOUT>` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/Mapper.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/Mapper.java) )

- key/value ペアを受け取り，中間値である key/value ペアを出力する
    - 出力した中間値は集約され，key でソートした後 `Reducer` に送られる
        - この挙動は `Comparator`, `Partitioner`, `Combiner` を定義することで細かく制御できる（任意）
    - `Reducer` がない場合は，ソートされず `OutputFormat` に直接書き込まれる
- 処理は次の順番に行われる：
    1. `setup(Context)` を実行し初期化処理を行う（任意）
        - 使い方の例：[What is the Mapper of Reducer setup() used for?](https://stackoverflow.com/questions/25432598/what-is-the-mapper-of-reducer-setup-used-for)
    1. `InputSplit` から生成される各 key/value ペアについて `map(KEYIN,VALUEIN,Context)` で処理する
        - `Context.write(KEYOUT,VALUEOUT)` で中間値の key/value ペアを出力する
        - デフォルト実装は恒等写像（identity mapping）を行う
    1. `cleanup(Context)` で後処理を行う（任意）
    - これらの制御は `run(Context)` 内で行う
        - これをオーバーライドすることでより複雑な動作をさせることが可能（任意）


### `class Reducer<KEYIN,VALUEIN,KEYOUT,VALUEOUT>` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/Reducer.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/Reducer.java) )

- 同じ key を持つ中間値を集約し，値を出力する
- デフォルトでの `Reducer` の数は 1
    - つまり，すべての `Mapper` タスクの出力は 1 つの `Reducer` タスクで処理される
    - `Job.setNumReduceTasks(int)` で数を変更できる
- 処理は以下の手順で行われる：
    1. Shuffle
        - HTTP 通信で各 Mapper からソート済みの出力をコピーしてくる
    1. Sort
        - `Reducer` への入力を key でマージソートする
            - 異なる `Mapper` が同じ key を出力する可能性があるため
        - Shuffle と Sort のフェーズは同時に行われる
        - Secondary Sort を利用すればより複雑な制御が可能（任意）
    1. Reduce
        - 各 key に対して `reduce(KEYIN,Iterable<VALUEIN>,Context)` で処理する
            - 処理結果は `Context.write(KEYOUT,VALUEOUT)` で出力され，`RecordWriter` へと渡される
        - `setup(Context)`, `cleanup(Context)`, `run(Context)` の流れは `Mapper` と同じ


## 処理結果の出力


### `abstract class OutputFormat<K,V>` ( [doc](https://hadoop.apache.org/docs/stable3/hadoop-mapreduce-client/hadoop-mapreduce-client-core/apidocs/org/apache/hadoop/mapreduce/OutputFormat.html) / [src](https://github.com/apache/hadoop/blob/trunk/hadoop-mapreduce-project/hadoop-mapreduce-client/hadoop-mapreduce-client-core/src/main/java/org/apache/hadoop/mapreduce/OutputFormat.java) )

- ジョブの出力データの仕様を定義する
- `checkOutputSpecs(JobContext)` でシステムが出力データの仕様を満たし得るかどうかをチェックする
    - 指定した出力ディレクトリがすでに存在していないかどうか，など
    - ジョブを送信した時点で実行される
- `getRecordWriter(TaskAttemptContext)` で `RecordWriter<K,V>` を生成する
    - `Reducer` が出力した key/value ペアは `RecordWriter` を経てファイルなどに出力される
