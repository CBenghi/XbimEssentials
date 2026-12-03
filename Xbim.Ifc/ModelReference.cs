using Xbim.Common;
using Xbim.Ifc4.Interfaces;

namespace Xbim.Ifc
{
    /// <summary>
    /// A reference from a federation to another model, passed to an <see cref="IReferencedModelResolver"/>
    /// </summary>
    public class ModelReference
    {
        /// <summary>
        /// Creates a new reference
        /// </summary>
        /// <param name="documentInformation">The entity that records the reference in the referencing model</param>
        /// <param name="referencingModelPath">Path of the referencing model, if known</param>
        public ModelReference(IIfcDocumentInformation documentInformation, string referencingModelPath)
        {
            DocumentInformation = documentInformation;
            ReferencingModelPath = referencingModelPath;
        }

        /// <summary>
        /// The entity that records the reference. Its <see cref="IIfcDocumentInformation.HasDocumentReferences"/>
        /// gives the <see cref="IIfcDocumentReference"/> instances linked to it, if any.
        /// </summary>
        /// <remarks>Federations written by xbim so far store the location of the referenced model in
        /// <see cref="IIfcDocumentInformation.Name"/>, without any document reference.</remarks>
        public IIfcDocumentInformation DocumentInformation { get; }

        /// <summary>
        /// The model that contains the reference
        /// </summary>
        public IModel ReferencingModel => DocumentInformation?.Model;

        /// <summary>
        /// Path of the referencing model, or null or empty if it is not known
        /// </summary>
        public string ReferencingModelPath { get; }
    }
}
