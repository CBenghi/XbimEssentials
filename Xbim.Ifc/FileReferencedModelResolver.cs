using System.Collections.Generic;
using System.IO;
using System.Linq;

namespace Xbim.Ifc
{
    /// <summary>
    /// Default <see cref="IReferencedModelResolver"/>, which looks for referenced models in the file system.
    /// </summary>
    /// <remarks>Candidates are the locations of the linked document references, then the name of the document information.
    /// The first candidate that exists is used, either as it is or, if relative, in the folder of the referencing store,
    /// then of the root model, then of the file named in the header.</remarks>
    public class FileReferencedModelResolver : IReferencedModelResolver
    {
        /// <inheritdoc/>
        public ResolvedModelReference Resolve(ModelReference reference)
        {
            var searchPaths = GetSearchPaths(reference);

            // for legacy purposes we should be able to load files from the name inside the document information
            // but the correct approach seems to be to have that data using the HasDocumentReferences property:
            // in the specs we read that 
            // "The actual content of the document is not defined in IFC ; instead, it can be found following the reference given to IfcDocumentReference."
            //
            var documentInformation = reference.DocumentInformation;
            var candidates = documentInformation.HasDocumentReferences
                .Select(x => x.Location.HasValue ? (string)x.Location.Value : null)
                .ToList();
            candidates.Add(documentInformation.Name.ToString()); // this is for legacy in xbim federations

            foreach (var candidate in candidates)
            {
                if (File.Exists(candidate))
                    return new ResolvedModelReference(candidate);
                if (Path.IsPathRooted(candidate))
                    continue;
                foreach (var searchPath in searchPaths)
                {
                    var combined = Path.Combine(searchPath, candidate);
                    if (File.Exists(combined))
                        return new ResolvedModelReference(combined);
                }
            }
            return null;
        }

        private static List<string> GetSearchPaths(ModelReference reference)
        {
            var searchPaths = new List<string>();
            if (reference.ReferencingModel is IfcStore referencingStore)
            {
                searchPaths.Add(new FileInfo(referencingStore.FileName).DirectoryName);
            }
            if (!string.IsNullOrEmpty(reference.ReferencingModelPath))
            {
                searchPaths.Add(new FileInfo(reference.ReferencingModelPath).DirectoryName);
            }
            var headerFileName = reference.ReferencingModel?.Header?.FileName?.Name;
            if (Path.IsPathRooted(headerFileName))
            {
                searchPaths.Add(Path.GetDirectoryName(headerFileName));
            }
            return searchPaths;
        }
    }
}
