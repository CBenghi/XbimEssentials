using Microsoft.VisualStudio.TestTools.UnitTesting;
using System;
using System.IO;
using System.Linq;
using Xbim.Ifc4.Interfaces;

namespace Xbim.IO.Tests
{
    [TestClass]
    public class EsentParsingTests
    {
        // this test is known to fail at the moment.
        // it's a desired tolerance feature, not yet accomplished
        //
        [TestMethod]
        [Ignore]
        public void ForConsideration_Issue107OnEsentModel()
        {
            // a merged PR on issue 107 makes the memory model more tolerant of bad files.
            // the same does not apply to the database version though.
            //
            using (var model = new Esent.EsentModel(new Ifc2x3.EntityFactoryIfc2x3()))
            {
                var temp = Path.GetTempPath() + Guid.NewGuid() + ".zip";
                File.Copy("TestFiles\\Issue107.zip", temp);
                try
                {
                    var errCount = model.CreateFrom(temp);
                }
                finally
                {
                    if (File.Exists(temp))
                        File.Delete(temp);
                }
            }
        }

        /// <summary>
        /// Files written with the old Microsoft C runtime spell NaN and infinity as -1.#IND, 1.#INF and -1.#INF.
        /// The memory model reads them; the Esent import used to throw on them.
        /// </summary>
        [TestMethod]
        public void ImportReadsCRuntimeSpecialFloats()
        {
            var ifc = Path.Combine(Path.GetTempPath(), Guid.NewGuid() + ".ifc");
            var db = Path.ChangeExtension(ifc, ".xbim");
            File.WriteAllText(ifc, "ISO-10303-21;\nHEADER;\nFILE_DESCRIPTION((''),'2;1');\nFILE_NAME('','',(''),(''),'','','');\n" +
                "FILE_SCHEMA(('IFC2X3'));\nENDSEC;\nDATA;\n#1=IFCCARTESIANPOINT((-1.#IND,1.#INF,-1.#INF));\nENDSEC;\nEND-ISO-10303-21;\n");
            try
            {
                using (var model = new Esent.EsentModel(new Ifc2x3.EntityFactoryIfc2x3()))
                {
                    Assert.IsTrue(model.CreateFrom(ifc, db, keepOpen: true));

                    var point = model.Instances.OfType<IIfcCartesianPoint>().Single();
                    Assert.IsTrue(double.IsNaN(point.X));
                    Assert.IsTrue(double.IsPositiveInfinity(point.Y));
                    Assert.IsTrue(double.IsNegativeInfinity(point.Z));
                }
            }
            finally
            {
                File.Delete(ifc);
                File.Delete(db);
            }
        }
    }
}
