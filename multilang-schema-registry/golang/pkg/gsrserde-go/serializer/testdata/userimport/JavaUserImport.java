import com.amazonaws.services.schemaregistry.common.configs.GlueSchemaRegistryConfiguration;
import com.amazonaws.services.schemaregistry.serializers.SerializationDataEncoder;
import com.amazonaws.services.schemaregistry.serializers.protobuf.ProtobufSerializer;
import com.google.protobuf.DescriptorProtos.FileDescriptorProto;
import com.google.protobuf.Descriptors.FileDescriptor;
import com.google.protobuf.DynamicMessage;
import com.google.protobuf.TextFormat;
import java.nio.file.Files;
import java.nio.file.Paths;
import java.util.*;

// Writes java-schema.txt and java-record.bin for one fixture. See README.md.
//
// Arguments: descriptorSetFile rootFile messageFullName textprotoFile outDir.
//
// The descriptor set comes from protoc --include_imports. So the descriptors
// are the ones a generated Java class carries.
public class JavaUserImport {
    static Map<String, FileDescriptorProto> protos = new HashMap<>();
    static Map<String, FileDescriptor> built = new HashMap<>();

    static FileDescriptor build(String name) throws Exception {
        if (built.containsKey(name)) return built.get(name);
        FileDescriptorProto proto = protos.get(name);
        List<FileDescriptor> deps = new ArrayList<>();
        for (String dep : proto.getDependencyList()) deps.add(build(dep));
        FileDescriptor fd = FileDescriptor.buildFrom(proto, deps.toArray(new FileDescriptor[0]));
        built.put(name, fd);
        return fd;
    }

    // Generated Java classes resolve the custom options of their imports. The
    // registry gives the descriptors read here the same view.
    static com.google.protobuf.ExtensionRegistry registry() {
        com.google.protobuf.ExtensionRegistry registry = com.google.protobuf.ExtensionRegistry.newInstance();
        metadata.ProtobufSchemaMetadata.registerAllExtensions(registry);
        return registry;
    }

    public static void main(String[] args) throws Exception {
        String rootFile = args[1], messageName = args[2];
        com.google.protobuf.DescriptorProtos.FileDescriptorSet set =
            com.google.protobuf.DescriptorProtos.FileDescriptorSet.parseFrom(Files.readAllBytes(Paths.get(args[0])), registry());
        for (FileDescriptorProto p : set.getFileList()) protos.put(p.getName(), p);
        FileDescriptor fd = build(rootFile);
        String[] path = (fd.getPackage().isEmpty() ? messageName : messageName.substring(fd.getPackage().length() + 1)).split("\\.");
        com.google.protobuf.Descriptors.Descriptor type = fd.findMessageTypeByName(path[0]);
        for (int i = 1; i < path.length; i++) type = type.findNestedTypeByName(path[i]);
        DynamicMessage.Builder builder = DynamicMessage.newBuilder(type);
        TextFormat.merge(new String(Files.readAllBytes(Paths.get(args[3]))), builder);
        DynamicMessage message = builder.build();

        Map<String, Object> config = new HashMap<>();
        config.put("region", "us-east-1");
        GlueSchemaRegistryConfiguration configs = new GlueSchemaRegistryConfiguration(config);
        ProtobufSerializer serializer = new ProtobufSerializer(configs);
        String text = serializer.getSchemaDefinition(message);
        byte[] payload = serializer.serialize(message);
        byte[] record = new SerializationDataEncoder(configs).write(payload,
            UUID.fromString("01020304-0506-0708-090a-0b0c0d0e0f10"));
        Files.write(Paths.get(args[4], "java-schema.txt"), text.getBytes("UTF-8"));
        Files.write(Paths.get(args[4], "java-record.bin"), record);
        System.out.println(text);
        System.out.println(Arrays.toString(payload));
    }
}
