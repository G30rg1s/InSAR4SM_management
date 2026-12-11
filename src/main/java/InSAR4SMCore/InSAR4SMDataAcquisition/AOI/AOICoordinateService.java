package InSAR4SMCore.InSAR4SMDataAcquisition.AOI;

import org.geotools.api.referencing.FactoryException;
import org.geotools.api.referencing.operation.MathTransform;
import org.geotools.api.referencing.operation.TransformException;
import org.geotools.geometry.jts.JTS;
import org.geotools.referencing.CRS;
import org.locationtech.jts.geom.Geometry;
import org.springframework.stereotype.Service;

@Service
public class AOICoordinateService {

    private final MathTransform to3035;
    private final MathTransform to4326;

    public AOICoordinateService() throws FactoryException {

        var wgs84 = CRS.decode("EPSG:4326", true);
        var europeanCRS = CRS.decode("EPSG:3035", true);

        this.to3035 = CRS.findMathTransform(wgs84, europeanCRS);
        this.to4326 = CRS.findMathTransform(europeanCRS, wgs84);
    }

    public Geometry toEuropeanCRS(Geometry geometry)
            throws TransformException {

        return transform(geometry, 4326, 3035, to3035);
    }

    public Geometry toWGS84(Geometry geometry)
            throws TransformException {

        return transform(geometry, 3035, 4326, to4326);
    }

    private Geometry transform(
            Geometry geometry,
            int sourceSRID,
            int targetSRID,
            MathTransform transformation
    ) throws TransformException {

        if (geometry == null || geometry.getSRID() != sourceSRID) {
            throw new IllegalArgumentException(
                    "Expected geometry with SRID " + sourceSRID
            );
        }

        Geometry result = JTS.transform(geometry, transformation);

        result.setSRID(targetSRID);

        return result;
    }
}