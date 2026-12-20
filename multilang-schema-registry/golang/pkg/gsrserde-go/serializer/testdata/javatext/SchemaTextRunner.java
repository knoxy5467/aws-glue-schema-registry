import com.amazonaws.services.schemaregistry.common.configs.GlueSchemaRegistryConfiguration;
import com.amazonaws.services.schemaregistry.serializers.avro.AvroSerializer;
import com.amazonaws.services.schemaregistry.serializers.json.JsonDataWithSchema;
import com.amazonaws.services.schemaregistry.serializers.json.JsonSerializer;
import com.amazonaws.services.schemaregistry.serializers.protobuf.ProtobufSerializer;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.DescriptorProtos.FileDescriptorSet;
import com.google.protobuf.Descriptors.Descriptor;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.ExtensionRegistry;
import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.*;
import org.apache.avro.Schema;
import org.apache.avro.generic.GenericData;

// Writes the schema text that the Java client registers, byte for byte, to
// files. It calls getSchemaDefinition of each serializer and makes no AWS call.
// See README.md.
//   proto <manifest.tsv> <pbDir> <outDir>
//     A manifest row is group, label, include root and file, tab-separated.
//     <pbDir>/<label>.pb is the protoc descriptor set of the file.
//     It writes <outDir>/<label>/<Message>.txt per top-level message.
//   avro  <inDir> <outDir>                  one <name>.java.txt per <name>.avsc.
//   json  <inDir> <outDir>                  one <name>.java.txt per <name>.json.
// A failure is written as <name>.error so that it shows in the comparison.
public class SchemaTextRunner {
    static Map<String, FileDescriptorProto> protos;
    static Map<String, FileDescriptor> built;

    static GlueSchemaRegistryConfiguration configs() {
        Map<String, Object> config = new HashMap<>();
        config.put("region", "us-east-1");
        return new GlueSchemaRegistryConfiguration(config);
    }

    static FileDescriptor build(String name) throws Exception {
        if (built.containsKey(name)) return built.get(name);
        FileDescriptorProto proto = protos.get(name);
        List<FileDescriptor> deps = new ArrayList<>();
        for (String dep : proto.getDependencyList()) deps.add(build(dep));
        FileDescriptor fd = FileDescriptor.buildFrom(proto, deps.toArray(new FileDescriptor[0]));
        built.put(name, fd);
        return fd;
    }

    static void write(Path p, String s) throws Exception {
        Files.createDirectories(p.getParent());
        Files.write(p, s.getBytes(StandardCharsets.UTF_8));
    }

    static void proto(String manifest, String pbDir, String outDir) throws Exception {
        ProtobufSerializer serializer = new ProtobufSerializer(configs());
        ExtensionRegistry registry = ExtensionRegistry.newInstance();
        metadata.ProtobufSchemaMetadata.registerAllExtensions(registry);
        for (String line : Files.readAllLines(Paths.get(manifest), StandardCharsets.UTF_8)) {
            String[] f = line.split("\t");
            String label = f[1], rel = f[3];
            Path pb = Paths.get(pbDir, label + ".pb");
            Path out = Paths.get(outDir, label);
            if (!Files.exists(pb)) { write(out.resolve("NO_DESCRIPTOR"), "protoc rejected the file\n"); continue; }
            try {
                protos = new HashMap<>();
                built = new HashMap<>();
                FileDescriptorSet set = FileDescriptorSet.parseFrom(Files.readAllBytes(pb), registry);
                for (FileDescriptorProto p : set.getFileList()) protos.put(p.getName(), p);
                FileDescriptor fd = build(rel);
                if (fd.getMessageTypes().isEmpty()) { write(out.resolve("NO_MESSAGE"), ""); continue; }
                for (Descriptor d : fd.getMessageTypes()) {
                    String text = serializer.getSchemaDefinition(DynamicMessage.getDefaultInstance(d));
                    write(out.resolve(d.getName() + ".txt"), text);
                }
            } catch (Throwable t) {
                write(out.resolve("ERROR"), t.toString() + "\n");
            }
        }
    }

    static File[] list(String dir, String ext) {
        File[] files = new File(dir).listFiles((d, n) -> n.endsWith(ext));
        Arrays.sort(files);
        return files;
    }

    static void avro(String inDir, String outDir) throws Exception {
        AvroSerializer serializer = new AvroSerializer();
        for (File f : list(inDir, ".avsc")) {
            String name = f.getName().replaceAll("\\.avsc$", "");
            Path out = Paths.get(outDir, name + ".java.txt");
            try {
                String text = new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8);
                Schema schema = new Schema.Parser().parse(text);
                Object container;
                switch (schema.getType()) {
                    case RECORD: container = new GenericData.Record(schema); break;
                    case ENUM: container = new GenericData.EnumSymbol(schema, schema.getEnumSymbols().get(0)); break;
                    case FIXED: container = new GenericData.Fixed(schema); break;
                    case ARRAY: container = new GenericData.Array<Object>(0, schema); break;
                    default: throw new IllegalArgumentException("no container for " + schema.getType());
                }
                write(out, serializer.getSchemaDefinition(container));
            } catch (Throwable t) {
                write(Paths.get(outDir, name + ".error"), t.toString() + "\n");
            }
        }
    }

    static void json(String inDir, String outDir) throws Exception {
        JsonSerializer serializer = new JsonSerializer(configs());
        for (File f : list(inDir, ".json")) {
            String name = f.getName().replaceAll("\\.json$", "");
            try {
                String text = new String(Files.readAllBytes(f.toPath()), StandardCharsets.UTF_8);
                write(Paths.get(outDir, name + ".java.txt"),
                    serializer.getSchemaDefinition(JsonDataWithSchema.builder(text, "{}").build()));
            } catch (Throwable t) {
                write(Paths.get(outDir, name + ".error"), t.toString() + "\n");
            }
        }
    }

    public static void main(String[] a) throws Exception {
        switch (a[0]) {
            case "proto": proto(a[1], a[2], a[3]); break;
            case "avro": avro(a[1], a[2]); break;
            case "json": json(a[1], a[2]); break;
            default: throw new IllegalArgumentException(a[0]);
        }
    }
}
