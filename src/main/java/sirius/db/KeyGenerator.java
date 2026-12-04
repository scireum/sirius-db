/*
 * Made with all the love in the world
 * by scireum in Stuttgart, Germany
 *
 * Copyright by scireum GmbH
 * https://www.scireum.de - info@scireum.de
 */

package sirius.db;

import com.google.common.io.BaseEncoding;
import sirius.kernel.di.std.Register;

import java.security.SecureRandom;
import java.util.HexFormat;

/**
 * Used to generate IDs or keys in distributed environments where numeric sequences aren't suitable.
 * <p>
 * All IDs are drawn from a cryptographically strong random number generator, so that no ID can be derived from
 * another one.
 */
@Register(classes = KeyGenerator.class)
public class KeyGenerator {

    private static final int ID_LENGTH_BYTES = 16;
    private static final int SECURE_ID_LENGTH_BYTES = 32;

    private final SecureRandom random = new SecureRandom();

    /**
     * Generates a unique random ID.
     *
     * @return a random ID of 128 bits in base 32 encoding (26 characters)
     */
    public String generateId() {
        byte[] randomBytes = new byte[ID_LENGTH_BYTES];
        random.nextBytes(randomBytes);
        return BaseEncoding.base32Hex().encode(randomBytes).replace("=", "");
    }

    /**
     * Generates a long unique ID.
     * <p>
     * Due to its length and secure generation pattern, such IDs are suitable for auth tokens and the like.
     *
     * @return a newly generated secure unique ID of 256 bits as lowercase hex string (64 characters)
     */
    public String generateSecureId() {
        byte[] randomBytes = new byte[SECURE_ID_LENGTH_BYTES];
        random.nextBytes(randomBytes);
        return HexFormat.of().formatHex(randomBytes);
    }
}
