import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Paths;

// Writes Double.toString for doubles given as hex bits, one per line.
//   java DoubleToString.java <bits file> <output file>
// The output line is the bits, a space and the text. Put a row name in front
// to make a line of double17.txt. Run it on Java 17, as the Java client does.
// Java 19 and later print other digits for some values.
public class DoubleToString {
    public static void main(String[] args) throws IOException {
        try (BufferedReader in = Files.newBufferedReader(Paths.get(args[0]), StandardCharsets.UTF_8);
             BufferedWriter out = Files.newBufferedWriter(Paths.get(args[1]), StandardCharsets.UTF_8)) {
            String line;
            while ((line = in.readLine()) != null) {
                double d = Double.longBitsToDouble(Long.parseUnsignedLong(line.trim(), 16));
                out.write(line.trim() + " " + Double.toString(d) + "\n");
            }
        }
    }
}
