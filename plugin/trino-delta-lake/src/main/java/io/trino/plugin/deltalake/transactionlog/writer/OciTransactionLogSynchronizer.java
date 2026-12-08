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
package io.trino.plugin.deltalake.transactionlog.writer;

import com.google.inject.Inject;
import io.airlift.log.Logger;
import io.airlift.slice.Slice;
import io.airlift.slice.Slices;
import io.trino.filesystem.FileMayHaveAlreadyExistedException;
import io.trino.filesystem.Location;
import io.trino.filesystem.TrinoFileSystem;
import io.trino.filesystem.TrinoInput;
import io.trino.plugin.deltalake.DeltaLakeFileSystemFactory;
import io.trino.plugin.deltalake.DeltaLakeTableCredentials;
import io.trino.spi.connector.ConnectorSession;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.FileAlreadyExistsException;
import java.util.Optional;

import static com.google.common.base.Preconditions.checkArgument;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Objects.requireNonNull;

public class OciTransactionLogSynchronizer
        implements TransactionLogSynchronizer
{
    private static final Logger log = Logger.get(OciTransactionLogSynchronizer.class);

    private final DeltaLakeFileSystemFactory fileSystemFactory;

    @Inject
    public OciTransactionLogSynchronizer(DeltaLakeFileSystemFactory fileSystemFactory)
    {
        this.fileSystemFactory = requireNonNull(fileSystemFactory, "fileSystemFactory is null");
    }

    // This approach should be compatible with OSS Delta Lake.
    // https://github.com/delta-io/delta/blob/225e2bbf9ecaf034d08ef8d2fee1929e51c951bf/contribs/src/main/scala/io/delta/storage/OracleCloudLogStore.scala
    @Override
    public void write(ConnectorSession session, Optional<DeltaLakeTableCredentials> tableCredentials, String clusterId, Location newLogEntryPath, byte[] entryContents)
    {
        // This is key to ensuring that two different queries/clusters can never write the same transaction log entry contents.
        // Contents-based checks are used to recover when OCI write succeeds on the server, but is retried on the client and then fails.
        String contentsAsString = new String(entryContents, UTF_8);
        checkArgument(contentsAsString.contains(session.getQueryId()), "Committed transaction log contents must contain the query ID: [%s]", contentsAsString);

        TrinoFileSystem fileSystem = fileSystemFactory.create(session, tableCredentials);
        try {
            fileSystem.newOutputFile(newLogEntryPath).createExclusive(entryContents);
        }
        catch (FileAlreadyExistsException e) {
            throw new TransactionConflictException("Conflict detected while writing Transaction Log entry %s to OCI".formatted(newLogEntryPath), e);
        }
        catch (FileMayHaveAlreadyExistedException mayExistException) {
            // Check if the object was actually created by a previous attempt of OCI SDK's implicit retries
            try {
                if (isCreatedByUs(fileSystem, newLogEntryPath, entryContents)) {
                    // This should be a rare situation. Since we're masking a potential problem, log so that it surfaces if it becomes frequent.
                    log.warn(
                            """
                            Potential conflict falsely detected while writing Transaction Log entry %s to OCI. \
                            This may happen in rare cases when network retries are involved. \
                            If this happens frequently, consider inspecting network infrastructure between Trino and OCI.""",
                            newLogEntryPath);
                }
                else {
                    throw new TransactionConflictException("Conflict detected while writing Transaction Log entry %s to OCI".formatted(newLogEntryPath), mayExistException);
                }
            }
            catch (IOException | RuntimeException verificationException) {
                TransactionConflictException conflictException = new TransactionConflictException(
                        "Potential conflict suspected while writing Transaction Log entry %s to OCI. Conflicting object provenance could not be verified".formatted(newLogEntryPath),
                        verificationException);
                conflictException.addSuppressed(mayExistException);
                throw conflictException;
            }
        }
        catch (IOException e) {
            // The entry may have been created by an attempt that got no response
            try {
                if (isCreatedByUs(fileSystem, newLogEntryPath, entryContents)) {
                    log.warn(
                            e,
                            """
                            Writing Transaction Log entry %s to OCI failed, but the entry was created with the contents written. \
                            This may happen in rare cases when network retries are involved. \
                            If this happens frequently, consider inspecting network infrastructure between Trino and OCI.""",
                            newLogEntryPath);
                    return;
                }
            }
            catch (IOException | RuntimeException verificationException) {
                e.addSuppressed(verificationException);
            }
            throw new UncheckedIOException(e);
        }
    }

    private static boolean isCreatedByUs(TrinoFileSystem fileSystem, Location location, byte[] entryContents)
            throws IOException
    {
        try (TrinoInput trinoInput = fileSystem.newInputFile(location).newInput()) {
            Slice readBack = trinoInput.readTail(entryContents.length + 1);
            // The contents are unique per query, so if they match, we know we created it
            return readBack.equals(Slices.wrappedBuffer(entryContents));
        }
    }

    @Override
    public boolean isUnsafe()
    {
        return false;
    }
}
