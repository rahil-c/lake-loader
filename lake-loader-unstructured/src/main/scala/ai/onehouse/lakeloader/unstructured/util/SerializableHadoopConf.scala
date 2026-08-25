/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package ai.onehouse.lakeloader.unstructured.util

import org.apache.hadoop.conf.Configuration

import java.io.{IOException, ObjectInputStream, ObjectOutputStream}

/**
 * Ships the driver's Hadoop configuration to executors. Spark's own wrapper is private to the
 * spark package, and rebuilding a bare Configuration on the executor would drop object-store
 * credentials and endpoint settings.
 */
class SerializableHadoopConf(@transient private var conf: Configuration) extends Serializable {

  def value: Configuration = conf

  @throws(classOf[IOException])
  private def writeObject(out: ObjectOutputStream): Unit = {
    out.defaultWriteObject()
    conf.write(out)
  }

  @throws(classOf[IOException])
  private def readObject(in: ObjectInputStream): Unit = {
    in.defaultReadObject()
    conf = new Configuration(false)
    conf.readFields(in)
  }
}

object SerializableHadoopConf {
  def apply(conf: Configuration): SerializableHadoopConf = new SerializableHadoopConf(conf)
}
